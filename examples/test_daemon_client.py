#!/usr/bin/env python3
"""Home-resolution parity tests for daemon-client.py.

The table mirrors core `resolve_home_from_env`
(crates/agents-core/src/config.rs) case for case: the
example must find the same home the CLI/daemon/MCP would,
or it reads the local credential from the wrong directory.
Run: python3 -m unittest discover -s examples -p 'test_*.py'
(also run by scripts/smoke.sh).
"""

import importlib.util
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


if __name__ == "__main__":
    unittest.main()
