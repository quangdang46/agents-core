#!/usr/bin/env python3
"""Tests for daemon-client.py.

Home-resolution parity: the table mirrors core
`resolve_home_from_env` (crates/agents-core/src/config.rs)
case for case — the example must find the same home the
CLI/daemon/MCP would, or it reads the local credential from
the wrong directory. Plus --subscribe argument validation
and the event-stream loop against a fake socket (the real
daemon path is covered by scripts/smoke.sh).
Run: python3 -m unittest discover -s examples -p 'test_*.py'
(also run by scripts/smoke.sh).
"""

import contextlib
import importlib.util
import io
import json
import os
import pathlib
import unittest

_spec = importlib.util.spec_from_file_location(
    "daemon_client", pathlib.Path(__file__).with_name("daemon-client.py")
)
daemon_client = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(daemon_client)
resolve_home = daemon_client.resolve_home
ClientError = daemon_client.ClientError


class ResolveHomeTest(unittest.TestCase):
    def resolve(self, explicit=None, **environ):
        return resolve_home(explicit, environ)

    def test_explicit_wins_over_env(self):
        self.assertEqual(
            self.resolve("/explicit", AGENTS_CORE_HOME="", PASEO_HOME="~/legacy"),
            "/explicit",
        )
        # Relative and whitespace-padded values are paths,
        # used byte-for-byte, never stripped.
        self.assertEqual(self.resolve("relative-home"), "relative-home")
        self.assertEqual(self.resolve(" /padded "), " /padded ")
        # VT is not ASCII whitespace for the core blank check.
        self.assertEqual(self.resolve("\v"), "\v")

    def test_explicit_blank_or_tilde_is_core_error(self):
        for bad in ("", "   ", "\t\n\f\r"):
            with self.assertRaises(ClientError) as caught:
                self.resolve(bad)
            self.assertEqual(
                str(caught.exception),
                "--home must not be empty (check AGENTS_CORE_HOME); "
                "omit it for the default ~/.agents-core",
            )
        for bad in ("~", "~/agents", "~\\agents"):
            with self.assertRaises(ClientError) as caught:
                self.resolve(bad)
            # Rust `{:?}` spelling: backslash itself escaped.
            shown = bad.replace("\\", "\\\\")
            self.assertEqual(
                str(caught.exception),
                f'--home "{shown}" is not expanded by agents; '
                "pass an absolute path or omit --home for ~/.agents-core",
            )

    def test_env_precedence_and_blank_rules(self):
        home = {"HOME": "/home/u"}
        self.assertEqual(
            self.resolve(AGENTS_CORE_HOME="/data", PASEO_HOME="/legacy", **home),
            "/data",
        )
        self.assertEqual(self.resolve(PASEO_HOME="/legacy", **home), "/legacy")
        self.assertEqual(self.resolve(**home), "/home/u/.agents-core")
        # Blank primary does not shadow a usable legacy home.
        for blank in ("", "   "):
            self.assertEqual(
                self.resolve(
                    AGENTS_CORE_HOME=blank, PASEO_HOME="/legacy", **home
                ),
                "/legacy",
            )
            # ...but with no legacy home it is an error naming
            # the primary, never a silent default.
            with self.assertRaises(ClientError) as caught:
                self.resolve(AGENTS_CORE_HOME=blank, **home)
            self.assertEqual(
                str(caught.exception),
                "AGENTS_CORE_HOME must not be empty; unset it or "
                "set PASEO_HOME, or omit both for the default ~/.agents-core",
            )
            with self.assertRaises(ClientError):
                self.resolve(AGENTS_CORE_HOME=blank, PASEO_HOME="", **home)
        # Blank legacy alone is unset.
        self.assertEqual(
            self.resolve(PASEO_HOME="  ", **home), "/home/u/.agents-core"
        )
        # VT-only env value is a (relative) path, not blank.
        self.assertEqual(self.resolve(AGENTS_CORE_HOME="\v", **home), "\v")

    def test_env_tilde_errors_name_the_variable(self):
        for environ, name, value in (
            ({"AGENTS_CORE_HOME": "~/agents"}, "AGENTS_CORE_HOME", "~/agents"),
            (
                {"AGENTS_CORE_HOME": "~", "PASEO_HOME": "/legacy"},
                "AGENTS_CORE_HOME",
                "~",
            ),
            ({"PASEO_HOME": "~/agents"}, "PASEO_HOME", "~/agents"),
            (
                {"AGENTS_CORE_HOME": "", "PASEO_HOME": "~/agents"},
                "PASEO_HOME",
                "~/agents",
            ),
        ):
            with self.assertRaises(ClientError) as caught:
                resolve_home(None, environ)
            self.assertEqual(
                str(caught.exception),
                f'{name} "{value}" is not expanded by agents; '
                "pass an absolute path or omit it for ~/.agents-core",
            )

    def test_home_fallback_mirrors_core_not_expanduser(self):
        # $HOME unset/empty: relative .agents-core, never the
        # passwd-database home expanduser("~") would invent.
        self.assertEqual(self.resolve(), ".agents-core")
        self.assertEqual(self.resolve(HOME=""), ".agents-core")
        # Whitespace/tilde $HOME is used as-is (only the
        # empty check applies to $HOME in the core).
        self.assertEqual(self.resolve(HOME="   "), "   /.agents-core")
        self.assertEqual(self.resolve(HOME="~"), "~/.agents-core")
        self.assertEqual(self.resolve(HOME="/home/u/"), "/home/u/.agents-core")
        self.assertEqual(self.resolve(HOME="/"), "/.agents-core")

    def test_non_utf8_home_is_honored_byte_for_byte(self):
        raw = os.fsdecode(b"/h\xff/x")
        self.assertEqual(self.resolve(raw), raw)
        self.assertEqual(self.resolve(AGENTS_CORE_HOME=raw), raw)
        self.assertEqual(self.resolve(PASEO_HOME=raw), raw)
        self.assertEqual(
            os.fsencode(self.resolve(HOME=raw)), b"/h\xff/x/.agents-core"
        )
        # A non-UTF-8 value is never blank and never tilde.
        self.assertEqual(self.resolve(os.fsdecode(b"\xff")), os.fsdecode(b"\xff"))


class SubscribeArgsTest(unittest.TestCase):
    def assert_usage_error(self, argv):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                daemon_client.main(argv)
        self.assertEqual(caught.exception.code, 2)

    def test_subscribe_arg_validation(self):
        self.assert_usage_error(["--subscribe", ""])
        self.assert_usage_error(["--subscribe", "x" * 257])
        self.assert_usage_error(["--max-events", "1"])
        self.assert_usage_error(["--subscribe", "a1", "--max-events", "0"])
        self.assert_usage_error(["--subscribe", "a1", "--max-events", "-2"])


class FakeWebSocket:
    """Queued inbound frames; exhaustion is the deadline."""

    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []

    def send_text(self, text):
        self.sent.append(json.loads(text))

    def recv_text(self):
        if not self.frames:
            raise daemon_client.ClientTimeout("timed out waiting for daemon frame")
        return json.dumps(self.frames.pop(0))


def session(message):
    return {"type": "session", "message": message}


class SubscribeStreamTest(unittest.TestCase):
    def run_stream(self, frames, max_events=None):
        ws = FakeWebSocket(frames)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            result = daemon_client.subscribe_stream(ws, "a1", max_events, "req-1")
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        return result, ws, lines

    def ack(self):
        return session(
            {
                "type": "agent.subscribe.response",
                "requestId": "req-1",
                "payload": {"agentId": "a1", "subscribed": True, "requestId": "req-1"},
            }
        )

    def event(self, kind):
        return session({"type": kind, "payload": {"agentId": "a1"}})

    def test_ack_then_events_until_max(self):
        result, ws, lines = self.run_stream(
            [self.ack(), self.event("agent.update"), self.event("agent.stream.update")],
            max_events=1,
        )
        self.assertEqual(result, 0)
        self.assertEqual(
            ws.sent,
            [
                {
                    "type": "agent.subscribe.request",
                    "requestId": "req-1",
                    "agentId": "a1",
                }
            ],
        )
        self.assertEqual(lines[0]["subscribed"], True)
        self.assertEqual(lines[1]["type"], "agent.update")
        self.assertEqual(len(lines), 2)

    def test_event_racing_ahead_of_ack_is_kept_after_it(self):
        result, _ws, lines = self.run_stream(
            [self.event("agent.stream.update"), self.ack()],
            max_events=1,
        )
        self.assertEqual(result, 0)
        self.assertEqual(lines[0]["subscribed"], True)
        self.assertEqual(lines[1]["type"], "agent.stream.update")

    def test_timeout_after_ack_ends_stream_cleanly(self):
        result, _ws, lines = self.run_stream([self.ack(), self.event("agent.update")])
        self.assertEqual(result, 0)
        self.assertEqual(len(lines), 2)

    def test_timeout_before_ack_is_an_error(self):
        ws = FakeWebSocket([])
        with self.assertRaises(daemon_client.ClientTimeout):
            daemon_client.subscribe_stream(ws, "a1", None, "req-1")

    def test_subscribe_rpc_error_raises(self):
        ws = FakeWebSocket(
            [
                session(
                    {
                        "type": "rpc_error",
                        "requestId": "req-1",
                        "error": {"code": "permission_denied", "message": "nope"},
                    }
                )
            ]
        )
        with self.assertRaises(ClientError) as caught:
            daemon_client.subscribe_stream(ws, "a1", None, "req-1")
        self.assertIn("permission_denied", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
