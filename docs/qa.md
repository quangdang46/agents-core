# QA

The bar for a change is four questions:

1. Does it work well?
2. Does it regress anything else?
3. Was it tested on every surface it affects?
4. Is there automated coverage, and is that coverage real?

Every pull request needs evidence for the questions its change touches.
Pull requests without evidence get closed.

## Evidence

Evidence is something someone else can look at:

- The commands you ran, pasted with their output
- The tests you added and their results
- Logs, requests, responses

Redact what you need to, keep the technical details. If an agent did the
work, submit its raw output. A summary drops the details someone else
needs to check it.

## Does it work well

Exercise the real path, not a stand-in: run the CLI command, start the
daemon against a scratch home and speak the protocol to it, or call the
MCP tool. Provider work needs verification against the real provider CLI
by someone who can tell that it worked. A fixture and the mock provider
prove the fixture parses, nothing more.

## Does it regress anything else

The core is composable by design, which means your change sits next to
features you didn't touch. A change to agent lifecycle affects archive,
subagents, schedules, and the daemon RPCs; a change to the timeline store
affects history delivery and migration.

Performance is part of this. If your change touches a hot path such as
stream coalescing, timeline folding, or git polling, submit before and
after numbers.

Protocol changes carry their own contract: an old client must parse a new
daemon's messages and a new daemon must parse an old client's. Read
[protocol-compatibility.md](protocol-compatibility.md) and say in the
pull request why both directions still hold.

## Every surface it affects

A core change can surface through the library, the CLI, the WebSocket
daemon, and the MCP server. Say which surfaces you covered:

| Surface | Tested | Notes |
| --- | --- | --- |
| Library (`agents-core`) | | |
| CLI (`agents`) | | |
| Daemon (WebSocket) | | |
| MCP (`agents-mcp`) | | |

Daemon and provider behavior also varies by operating system (process
spawning, paths, signals). Say which OS you tested on.

## Automated coverage that means something

Tests are evidence only when they exercise the real thing.

- A bug fix needs a regression test that fails on the old code for the
  reported reason.
- A feature needs tests that go through the same interface a caller uses.
- Store changes need tests against a real database file, including
  migration from the previous shape.

Tests that mock away the behavior, assert on internals, or pass against
the broken code claim coverage that isn't there.

[testing.md](testing.md) is the standard, including how to run the suites.
