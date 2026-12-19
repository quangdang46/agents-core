#!/usr/bin/env python3
"""Minimal daemon client example: list agents, stream events,
or create an agent and prompt it.

Standard library only -- the WebSocket framing below is the whole
client, so this file doubles as a readable sketch of the wire
protocol (see docs/rpc-namespacing.md and docs/rpc-index.md).

It connects to a running daemon, authenticates with the per-run
local credential from ``<home>/local-credential`` (the same file
the ``agents`` CLI reads), sends one ``agent.list.request``, and
prints the response payload as JSON.

With ``--subscribe AGENT_ID`` it instead sends
``agent.subscribe.request`` for that agent, prints the subscribe
acknowledgement as one JSON line, then prints each fan-out event
the daemon pushes for the agent (``agent.stream.update``,
``agent.update``, ...) as one JSON line per event, flushing as
they arrive. Streaming ends after ``--max-events`` events, when
``--timeout`` seconds have elapsed (exit 0), or on Ctrl-C
(exit 130).

With ``--create`` it instead sends ``agent.create.request``
(``--provider``, default ``mock``; ``--cwd``, default the
current directory) and prints the create payload as one JSON
line. Adding ``--prompt TEXT`` subscribes to the new agent,
sends ``agent.prompt.request``, prints the prompt
acknowledgement, then prints the agent's fan-out events until
the turn's terminal stream event (``turn_completed`` /
``turn_failed`` / ``turn_canceled``); a failed turn exits 1 and a
canceled turn exits 130 (the CLI's canceled-turn code).
``--timeout`` bounds the whole exchange, so give a real
provider more than the 10s default.

Usage:

    # start a daemon first (scratch home/port shown; the defaults
    # are ~/.agents-core and ws://127.0.0.1:6767)
    agents daemon start --home /tmp/agents-home --port 6767 &
    python3 examples/daemon-client.py ws://127.0.0.1:6767 --home /tmp/agents-home
    # stream one agent's events (id from the list output above)
    python3 examples/daemon-client.py ws://127.0.0.1:6767 \\
        --home /tmp/agents-home --subscribe <agent-id> --timeout 60
    # create a mock agent and prompt it (no provider CLI needed)
    python3 examples/daemon-client.py ws://127.0.0.1:6767 \\
        --home /tmp/agents-home --create --prompt "Say hello"

The local credential is owner-equivalent, so -- like the CLI --
this example refuses to send it to a non-loopback host. Remote
clients pair instead (``agents daemon pair --permissions viewer``;
see docs/permissions.md) and hello with the issued credential.
"""

import argparse
import base64
import hashlib
import ipaddress
import json
import math
import os
import socket
import struct
import sys
import time
from urllib.parse import urlparse

# The daemon accepts messages/frames up to 100 MiB; mirror that as
# the receive cap instead of buffering without bound.
MAX_MESSAGE_BYTES = 100 * 1024 * 1024
MAX_CREDENTIAL_BYTES = 4096
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class ClientError(Exception):
    pass


class ClientTimeout(ClientError):
    """The --timeout deadline elapsed. In subscribe mode that
    is the normal end of the stream (exit 0) once the
    subscription is acknowledged; everywhere else it is an
    error like any other ClientError."""


def parse_loopback_ws_url(url):
    """Validate ws:// + loopback host before any credential is read."""
    # urlparse silently strips tabs/newlines (WHATWG), and the
    # path is interpolated into the handshake request line: a
    # control/space/non-ASCII byte anywhere in the URL is a
    # request-smuggling shape, never a daemon URL. Query and
    # fragment have no meaning for this client and are refused
    # rather than silently dropped.
    if any(ord(c) <= 0x20 or ord(c) >= 0x7F for c in url):
        raise ClientError(
            "daemon URL must not contain control, space, or "
            "non-ASCII characters (percent-encode the path)"
        )
    if "?" in url or "#" in url:
        raise ClientError("daemon URL must not contain a query or fragment")
    try:
        parsed = urlparse(url)
        username, password, host = parsed.username, parsed.password, parsed.hostname
    except ValueError:
        raise ClientError(f"daemon URL is malformed: {url!r}")
    if parsed.scheme != "ws":
        raise ClientError("daemon URL must be ws:// (loopback only)")
    if username or password:
        raise ClientError("daemon URL must not contain userinfo")
    if not host:
        raise ClientError("daemon URL has no host")
    if host.lower() == "localhost":
        ip = ipaddress.ip_address("127.0.0.1")
    else:
        try:
            ip = ipaddress.ip_address(host)
        except ValueError:
            raise ClientError(
                f"refusing to send the local credential to non-loopback host {host!r}"
            )
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        if not ip.is_loopback:
            raise ClientError(
                f"refusing to send the local credential to non-loopback host {host!r}"
            )
    # parsed.port raises ValueError for a non-numeric or
    # out-of-range port; port 0 / an empty port is not a
    # connectable daemon either. All are ClientError, never a
    # traceback, and never silently remapped to 80.
    try:
        port = parsed.port
    except ValueError:
        raise ClientError(f"daemon URL has an invalid port: {parsed.netloc!r}")
    if port is None:
        if parsed.netloc.endswith(":"):
            raise ClientError("daemon URL has an empty port")
        port = 80
    elif not 1 <= port <= 65535:
        raise ClientError(f"daemon URL port {port} is out of range 1-65535")
    path = parsed.path or "/"
    if "\\" in path:
        raise ClientError("daemon URL path must not contain a backslash")
    return host, port, path


def read_local_credential(home):
    path = os.path.join(home, "local-credential")
    try:
        with open(path, "rb") as fh:
            raw = fh.read(MAX_CREDENTIAL_BYTES + 1)
    except FileNotFoundError:
        raise ClientError(
            f"no running daemon for home {home} (missing local-credential); "
            "start `agents daemon start`"
        )
    except OSError as e:
        raise ClientError(f"cannot read local-credential in {home}: {e}")
    if len(raw) > MAX_CREDENTIAL_BYTES:
        raise ClientError("local-credential file is oversized or invalid")
    try:
        token = raw.decode("utf-8", "strict").strip()
    except UnicodeDecodeError:
        raise ClientError("local-credential file is not valid UTF-8")
    if not token:
        raise ClientError("local-credential file is empty")
    return token


def _home_bytes(value):
    # os.fsencode recovers the raw bytes behind the
    # surrogateescape decoding of argv/environ, so a
    # non-UTF-8 home is honored byte-for-byte like the core.
    return os.fsencode(value)


def _is_blank_home(value):
    # Core `is_blank_home`: empty or all ASCII whitespace
    # (space, tab, LF, FF, CR -- not VT, not Unicode spaces).
    raw = _home_bytes(value)
    return len(raw) == 0 or all(b in b" \t\n\f\r" for b in raw)


def _is_tilde_home(value):
    raw = _home_bytes(value)
    return raw == b"~" or raw.startswith(b"~/") or raw.startswith(b"~\\")


def _rust_debug_home(value):
    # The core formats the tilde refusal with `{:?}` on the
    # lossy string: a double-quoted, escaped spelling.
    lossy = _home_bytes(value).decode("utf-8", "replace")
    out = []
    for char in lossy:
        if char == '"':
            out.append('\\"')
        elif char == "\\":
            out.append("\\\\")
        elif char == "\n":
            out.append("\\n")
        elif char == "\r":
            out.append("\\r")
        elif char == "\t":
            out.append("\\t")
        elif ord(char) < 0x20 or ord(char) == 0x7F:
            out.append("\\u{%x}" % ord(char))
        else:
            out.append(char)
    return '"' + "".join(out) + '"'


def _checked_home(source, value):
    if _is_blank_home(value):
        raise ClientError(
            f"{source} must not be empty; omit it for the default ~/.agents-core"
        )
    if _is_tilde_home(value):
        raise ClientError(
            f"{source} {_rust_debug_home(value)} is not expanded by agents; "
            "pass an absolute path or omit it for ~/.agents-core"
        )
    return value


def resolve_home(explicit, environ):
    """Mirror core `resolve_home_from_env` exactly.

    Explicit --home wins, then a non-blank AGENTS_CORE_HOME,
    then a non-blank legacy PASEO_HOME, then
    $HOME/.agents-core -- with $HOME unset/empty giving the
    relative `.agents-core` (never the passwd-database home
    `expanduser` would invent, and a whitespace/tilde $HOME
    used as-is). A blank primary does not shadow a usable
    legacy value; a blank primary with no legacy value is an
    error; a blank legacy value alone is unset. Blank is
    ASCII-whitespace-only and tilde values error from the
    flag and either env spelling; values are otherwise used
    byte-for-byte (surrounding whitespace is part of the
    path). Raises ClientError with the core's message.
    """
    if explicit is not None:
        if _is_blank_home(explicit):
            raise ClientError(
                "--home must not be empty (check AGENTS_CORE_HOME); "
                "omit it for the default ~/.agents-core"
            )
        if _is_tilde_home(explicit):
            raise ClientError(
                f"--home {_rust_debug_home(explicit)} is not expanded by agents; "
                "pass an absolute path or omit --home for ~/.agents-core"
            )
        return explicit
    legacy = environ.get("PASEO_HOME")
    if legacy is not None and _is_blank_home(legacy):
        legacy = None
    primary = environ.get("AGENTS_CORE_HOME")
    if primary is not None and not _is_blank_home(primary):
        return _checked_home("AGENTS_CORE_HOME", primary)
    if primary is not None:
        if legacy is not None:
            return _checked_home("PASEO_HOME", legacy)
        raise ClientError(
            "AGENTS_CORE_HOME must not be empty; unset it or set PASEO_HOME, "
            "or omit both for the default ~/.agents-core"
        )
    if legacy is not None:
        return _checked_home("PASEO_HOME", legacy)
    home = environ.get("HOME")
    if home:
        return os.path.join(home, ".agents-core")
    return ".agents-core"


class WebSocket:
    """Just enough RFC 6455 for text messages: masked client
    frames, fragmented server messages, ping/pong, close."""

    def __init__(self, host, port, path, deadline):
        self.deadline = deadline
        self.buf = b""
        timeout = self._remaining()
        try:
            self.sock = socket.create_connection((host, port), timeout=timeout)
        except (OSError, OverflowError) as e:
            raise ClientError(f"cannot connect to daemon at {host}:{port}: {e}")
        self._handshake(host, port, path)

    def _remaining(self):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise ClientTimeout("timed out waiting for daemon")
        return remaining

    def _read_exactly(self, count):
        while len(self.buf) < count:
            self.sock.settimeout(self._remaining())
            try:
                chunk = self.sock.recv(65536)
            except (socket.timeout, TimeoutError):
                raise ClientTimeout("timed out waiting for daemon frame")
            except (OSError, OverflowError) as e:
                raise ClientError(f"daemon connection error: {e}")
            if not chunk:
                raise ClientError("daemon closed the connection")
            self.buf += chunk
        out, self.buf = self.buf[:count], self.buf[count:]
        return out

    def _handshake(self, host, port, path):
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        authority = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {authority}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "\r\n"
        )
        self.sock.settimeout(self._remaining())
        try:
            self.sock.sendall(request.encode("ascii"))
        except (OSError, OverflowError) as e:
            raise ClientError(f"daemon connection error: {e}")
        # Read the response headers; anything past the blank line is
        # already WebSocket framing and stays in self.buf.
        while b"\r\n\r\n" not in self.buf:
            if len(self.buf) > 65536:
                raise ClientError("daemon handshake response is oversized")
            self.sock.settimeout(self._remaining())
            try:
                chunk = self.sock.recv(65536)
            except (socket.timeout, TimeoutError):
                raise ClientTimeout("timed out waiting for daemon handshake")
            except (OSError, OverflowError) as e:
                raise ClientError(f"daemon connection error: {e}")
            if not chunk:
                raise ClientError("daemon closed the connection during handshake")
            self.buf += chunk
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        lines = head.decode("iso-8859-1").split("\r\n")
        if " 101 " not in f" {lines[0]} ":
            raise ClientError(f"daemon refused the WebSocket upgrade: {lines[0]}")
        expected = base64.b64encode(
            hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
        ).decode("ascii")
        accept = None
        for line in lines[1:]:
            name, _, value = line.partition(":")
            if name.strip().lower() == "sec-websocket-accept":
                accept = value.strip()
        if accept != expected:
            raise ClientError("daemon handshake accept key mismatch")

    def send_text(self, text):
        self._send_frame(0x1, text.encode("utf-8"))

    def _send_frame(self, opcode, payload):
        mask = os.urandom(4)
        length = len(payload)
        if length < 126:
            header = struct.pack("!BB", 0x80 | opcode, 0x80 | length)
        elif length <= 0xFFFF:
            header = struct.pack("!BBH", 0x80 | opcode, 0x80 | 126, length)
        else:
            header = struct.pack("!BBQ", 0x80 | opcode, 0x80 | 127, length)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.settimeout(self._remaining())
        try:
            self.sock.sendall(header + mask + masked)
        except (OSError, OverflowError) as e:
            raise ClientError(f"daemon connection error: {e}")

    def recv_text(self):
        """Return the next complete text message, answering pings."""
        fragments = []
        total = 0
        while True:
            first, second = self._read_exactly(2)
            fin = bool(first & 0x80)
            opcode = first & 0x0F
            masked = bool(second & 0x80)
            length = second & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", self._read_exactly(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", self._read_exactly(8))
            if length > MAX_MESSAGE_BYTES or total + length > MAX_MESSAGE_BYTES:
                raise ClientError("daemon message exceeds the 100 MiB cap")
            mask = self._read_exactly(4) if masked else None
            payload = self._read_exactly(length)
            if mask is not None:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x9:  # ping -> pong, same payload
                self._send_frame(0xA, payload)
                continue
            if opcode == 0x8:  # close
                raise ClientError("daemon closed the connection")
            if opcode in (0x1, 0x2, 0x0):  # text / binary / continuation
                fragments.append(payload)
                total += len(payload)
                if fin:
                    return b"".join(fragments).decode("utf-8", "strict")
                continue
            # Pongs and anything else need no reply.

    def close(self):
        try:
            self._send_frame(0x8, b"")
        except Exception:
            pass
        self.sock.close()


def recv_json(ws):
    try:
        return json.loads(ws.recv_text())
    except (ValueError, UnicodeDecodeError) as e:
        raise ClientError(f"daemon sent invalid JSON: {e}")


def unwrap(frame):
    """Daemon messages arrive session-wrapped: {type: session,
    message: {...}}; hello.rejected is top-level."""
    if isinstance(frame, dict) and frame.get("type") == "session":
        inner = frame.get("message")
        if isinstance(inner, dict):
            return inner
    return frame


def print_json_line(value):
    # One compact JSON value per line, flushed: a streaming
    # consumer (pipe, smoke check) sees each event as it
    # arrives instead of at process exit.
    print(json.dumps(value, sort_keys=True), flush=True)


def raise_for_rpc_error(inner):
    error = inner.get("error") or {}
    if not isinstance(error, dict):
        error = {}
    raise ClientError(
        f"{error.get('code', 'rpc_error')}: {error.get('message', '')}"
    )


def list_agents(ws, request_id):
    ws.send_text(
        json.dumps(
            {
                "type": "agent.list.request",
                "requestId": request_id,
                "includeArchived": False,
            }
        )
    )
    while True:
        inner = unwrap(recv_json(ws))
        if not isinstance(inner, dict):
            continue  # unrelated/non-object broadcast frame
        if inner.get("requestId") != request_id:
            continue  # unrelated broadcast/update frame
        if inner.get("type") == "rpc_error":
            raise_for_rpc_error(inner)
        if inner.get("type") == "agent.list.response":
            print(json.dumps(inner.get("payload"), indent=2, sort_keys=True))
            return 0


def subscribe_stream(ws, agent_id, max_events, request_id):
    """Subscribe to one agent and print its fan-out events.

    The acknowledgement payload prints first, then one JSON
    line per event frame. Returns 0 after ``max_events``
    events (when set) or when the --timeout deadline elapses;
    a timeout before the acknowledgement is still an error.
    """
    ws.send_text(
        json.dumps(
            {
                "type": "agent.subscribe.request",
                "requestId": request_id,
                "agentId": agent_id,
            }
        )
    )
    # The subscription is live before the acknowledgement is
    # queued, so an event can race ahead of it: hold those
    # frames and print them after the ack, in arrival order,
    # instead of dropping them.
    pending = []
    while True:
        inner = unwrap(recv_json(ws))
        if not isinstance(inner, dict):
            continue
        if inner.get("requestId") == request_id:
            if inner.get("type") == "rpc_error":
                raise_for_rpc_error(inner)
            if inner.get("type") == "agent.subscribe.response":
                print_json_line(inner.get("payload"))
                break
            continue
        if len(pending) >= 1024:
            raise ClientError("daemon sent over 1024 events before the subscribe ack")
        pending.append(inner)
    seen = 0
    for inner in pending:
        print_json_line(inner)
        seen += 1
        if max_events is not None and seen >= max_events:
            return 0
    while max_events is None or seen < max_events:
        try:
            inner = unwrap(recv_json(ws))
        except ClientTimeout:
            return 0  # stream duration elapsed: normal end
        if not isinstance(inner, dict):
            continue
        if inner.get("requestId") == request_id:
            continue  # late/duplicate response frame, not an event
        print_json_line(inner)
        seen += 1
    return 0


TERMINAL_STREAM_EVENTS = ("turn_completed", "turn_failed", "turn_canceled")


def _await_response(ws, request_id, response_type, pending):
    """Read until the response for ``request_id``; frames that
    are not that response are appended to ``pending`` in
    arrival order (events can race ahead of an ack)."""
    while True:
        inner = unwrap(recv_json(ws))
        if not isinstance(inner, dict):
            continue
        if inner.get("requestId") == request_id:
            if inner.get("type") == "rpc_error":
                raise_for_rpc_error(inner)
            if inner.get("type") == response_type:
                return inner.get("payload")
            continue
        if len(pending) >= 1024:
            raise ClientError("daemon sent over 1024 events before the ack")
        pending.append(inner)


def create_and_prompt(ws, provider, cwd, prompt, request_id):
    """agent.create.request, then optionally subscribe +
    agent.prompt.request and stream until the terminal event.

    Prints the create payload, the subscribe ack, the prompt
    ack, and each event for the agent as one JSON line each.
    """
    ws.send_text(
        json.dumps(
            {
                "type": "agent.create.request",
                "requestId": f"{request_id}-create",
                "provider": provider,
                "cwd": cwd,
            }
        )
    )
    pending = []
    payload = _await_response(
        ws, f"{request_id}-create", "agent.create.response", pending
    )
    print_json_line(payload)
    agent = payload.get("agent") if isinstance(payload, dict) else None
    agent_id = agent.get("id") if isinstance(agent, dict) else None
    if not agent_id:
        raise ClientError("agent.create.response carried no agent id")
    if prompt is None:
        return 0
    # Subscribe before prompting so no turn event is missed;
    # events racing ahead of either ack are buffered, not lost.
    ws.send_text(
        json.dumps(
            {
                "type": "agent.subscribe.request",
                "requestId": f"{request_id}-subscribe",
                "agentId": agent_id,
            }
        )
    )
    ack = _await_response(
        ws, f"{request_id}-subscribe", "agent.subscribe.response", pending
    )
    print_json_line(ack)
    ws.send_text(
        json.dumps(
            {
                "type": "agent.prompt.request",
                "requestId": f"{request_id}-prompt",
                "agentId": agent_id,
                "prompt": prompt,
            }
        )
    )
    ack = _await_response(
        ws, f"{request_id}-prompt", "agent.prompt.response", pending
    )
    print_json_line(ack)
    while True:
        inner = pending.pop(0) if pending else unwrap(recv_json(ws))
        if not isinstance(inner, dict):
            continue
        event_payload = inner.get("payload")
        if not isinstance(event_payload, dict):
            continue
        if event_payload.get("agentId") != agent_id:
            continue  # another agent's fan-out, not this turn
        print_json_line(inner)
        event = event_payload.get("event")
        kind = event.get("type") if isinstance(event, dict) else None
        if inner.get("type") == "agent.stream.update" and kind in (
            TERMINAL_STREAM_EVENTS
        ):
            if kind == "turn_failed":
                raise ClientError(
                    f"turn failed: {event.get('error', 'unknown error')}"
                )
            if kind == "turn_canceled":
                return 130  # canceled turn, like the CLI
            return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="List agents from a running agents-core daemon, "
        "stream one agent's events with --subscribe, or create "
        "an agent (and prompt it) with --create."
    )
    parser.add_argument(
        "url",
        nargs="?",
        default="ws://127.0.0.1:6767",
        help="daemon WebSocket URL, loopback only (default %(default)s)",
    )
    parser.add_argument(
        "--home",
        default=None,
        help="core home holding local-credential (default: "
        "$AGENTS_CORE_HOME, else legacy $PASEO_HOME, else "
        "~/.agents-core; blank env values do not shadow)",
    )
    parser.add_argument(
        "--subscribe",
        metavar="AGENT_ID",
        default=None,
        help="stream fan-out events for this agent instead of "
        "listing agents (ack first, then one JSON line per event)",
    )
    parser.add_argument(
        "--create",
        action="store_true",
        help="create an agent instead of listing (prints the "
        "create payload as one JSON line)",
    )
    parser.add_argument(
        "--provider",
        default=None,
        metavar="ID",
        help="with --create, provider id (default mock)",
    )
    parser.add_argument(
        "--cwd",
        default=None,
        metavar="DIR",
        help="with --create, agent working directory "
        "(default: current directory)",
    )
    parser.add_argument(
        "--prompt",
        default=None,
        metavar="TEXT",
        help="with --create, prompt the new agent and stream "
        "its events until the turn settles",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        metavar="N",
        help="with --subscribe, exit after N events "
        "(default: stream until --timeout or Ctrl-C)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="overall deadline in seconds; with --subscribe it "
        "bounds the stream duration (default %(default)s)",
    )
    args = parser.parse_args(argv)
    # float() accepts nan/inf: a nan deadline never expires
    # and an inf one overflows socket timeouts, both as
    # tracebacks/hangs instead of a usage error.
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be a positive finite number")
    subscribe_bytes = None
    if args.subscribe is not None:
        try:
            subscribe_bytes = args.subscribe.encode("utf-8")
        except UnicodeEncodeError:
            subscribe_bytes = None  # non-UTF-8 argv: not a daemon id
    if args.subscribe is not None and (
        not subscribe_bytes or len(subscribe_bytes) > 256
    ):
        # Mirror the daemon's agentId bound as a usage error
        # instead of a round-trip rpc_error; an empty id would
        # otherwise read as a typo for the all-agents form,
        # which this example deliberately does not offer.
        parser.error("--subscribe requires a non-empty agent id (max 256 bytes)")
    if args.max_events is not None:
        if args.subscribe is None:
            parser.error("--max-events requires --subscribe")
        if args.max_events <= 0:
            parser.error("--max-events must be a positive integer")
    if args.create and args.subscribe is not None:
        parser.error("--create and --subscribe are mutually exclusive")
    for flag, value in (
        ("--provider", args.provider),
        ("--cwd", args.cwd),
        ("--prompt", args.prompt),
    ):
        if value is not None and not args.create:
            parser.error(f"{flag} requires --create")
        if value is not None and not value.strip():
            parser.error(f"{flag} must not be blank")

    # Home resolution mirrors the core exactly
    # (`resolve_home` above); a refusal is a usage error
    # (exit 2), like the CLI/daemon/MCP binaries.
    try:
        home = resolve_home(args.home, os.environ)
    except ClientError as e:
        parser.error(str(e))

    try:
        host, port, path = parse_loopback_ws_url(args.url)
        token = read_local_credential(home)
        deadline = time.monotonic() + args.timeout
        ws = WebSocket(host, port, path, deadline)
        try:
            ws.send_text(
                json.dumps(
                    {
                        "type": "hello",
                        "clientId": "daemon-client-example",
                        "clientType": "cli",
                        "protocolVersion": 1,
                        "capabilities": [
                            "evolvable_hello_rejection",
                            "background_agents",
                        ],
                        "auth": {"kind": "localCredential", "token": token},
                    }
                )
            )
            # Read until the session-wrapped server_info (auth
            # accepted) or a hello.rejected.
            while True:
                frame = recv_json(ws)
                if not isinstance(frame, dict):
                    raise ClientError("daemon sent a non-object frame")
                if frame.get("type") == "hello.rejected":
                    raise ClientError(
                        "daemon rejected the local credential "
                        f"(stale credential file?): {frame.get('reason', 'unknown')}"
                    )
                inner = unwrap(frame)
                if not isinstance(inner, dict):
                    raise ClientError("daemon sent a non-object frame")
                payload = inner.get("payload") or {}
                if not isinstance(payload, dict):
                    payload = {}
                if payload.get("status") == "server_info":
                    break

            request_id = f"daemon-client-example-{os.getpid()}"
            if args.create:
                return create_and_prompt(
                    ws,
                    args.provider or "mock",
                    args.cwd or os.getcwd(),
                    args.prompt,
                    request_id,
                )
            if args.subscribe is not None:
                return subscribe_stream(
                    ws, args.subscribe, args.max_events, request_id
                )
            return list_agents(ws, request_id)
        finally:
            ws.close()
    except ClientError as e:
        print(f"daemon-client: {e}", file=sys.stderr)
        return 1
    except BrokenPipeError:
        return 141
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
