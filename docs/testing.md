# Testing

## Philosophy

Tests prove behavior, not structure. Every test should answer: "what user-visible or API-visible behavior does this verify?"

## Test-driven development

Work in vertical slices: one test, one implementation, repeat. Each test responds to what you learned from the previous cycle.

```
RIGHT (vertical):
  RED→GREEN: test1→impl1
  RED→GREEN: test2→impl2
  RED→GREEN: test3→impl3

WRONG (horizontal):
  RED:   test1, test2, test3, test4, test5
  GREEN: impl1, impl2, impl3, impl4, impl5
```

Writing all tests first then all implementation produces bad tests — you end up testing imagined behavior instead of actual behavior.

## Fallible user actions

Every user action that can fail must expose the complete operation state in the UI:

- **Pending:** show immediate progress and prevent accidental duplicate submissions.
- **Success:** show the requested result, or a clear success acknowledgement when the result is not otherwise visible.
- **Failure:** keep an actionable error visible in the same context until the user retries or dismisses it.

Logs and console output are not user feedback. Neither is a platform API unless it is verified on every supported platform.

Every fallible action needs behavioral coverage for success and failure. The failure test must assert what the caller can see and do after the failure, not an internal state field or log line. Add distinct timeout or disconnect cases when they produce distinct recovery behavior.

## Determinism first

Tests must produce the same result every run:

- No conditional assertions or branching paths
- No reliance on timing, randomness, or network jitter
- No weak assertions (`toBeTruthy`, `toBeDefined`)
- Assert the full intended behavior, not fragments

```rust
// Bad: conditional and weak
if let Ok(result) = create_tool_call(input).await {
    assert!(result.id.is_some());
}

// Good: deterministic and explicit
let result = create_tool_call(input).await;
assert_eq!(result.unwrap_err().code(), "PROVIDER_TIMEOUT");
```

## Flaky tests are a bug

Never remove a test because it's flaky. Find the variance source (time, randomness, race condition, shared state, non-deterministic output, environment drift) and fix it.

## Real dependencies over mocks

Mocks are not the default. They require an explicit decision.

- **Database**: real test database, not a mock
- **APIs**: real APIs with test/sandbox credentials, not request mocks
- **File system**: temporary directory that gets cleaned up, not fs mocks

Ask: "will this still hold with real dependencies at runtime?" If no, don't mock.

### Use swappable adapters instead

When you need test isolation, design code so dependencies are injectable:

```rust
trait EmailSender {
    fn send(&self, to: &str, body: &str) -> Result<()>;
}

// Production: the real sender. Tests: an in-memory adapter that
// records what it was asked to send.
```

## End-to-end means end-to-end

When a test is labeled end-to-end, it calls the real service. No
environment variable gates, no conditional skipping, no mocking the
external dependency.

For the daemon, end-to-end means a real daemon process (or the real
session layer) over a real socket against an isolated core home, driven
through the same protocol a client uses. The daemon integration tests in
`crates/agents-daemon/tests/` are the shape to copy: start against a
temporary home, speak the wire protocol, assert on responses and stream
events, tear down.

Live provider verification is manual evidence, not a default test suite:
run the adapter against the installed, authenticated provider CLI and
record it in the pull request (see [providers.md](providers.md) and
[qa.md](qa.md)). Default suites use the mock provider and deterministic
fakes so missing credits, auth outages, and upstream model drift do not
block normal CI.

## Test organization

- Unit tests collocate with the module they test (`#[cfg(test)]` in the
  same file).
- Integration tests live in the crate's `tests/` directory and use only
  the crate's public API.
- Kernel contract tests live in `crates/paseo-core-protocol/tests/`;
  they pin byte-level compatibility of the store formats. Do not weaken
  them to make a change pass — a failing contract test means the format
  changed.
- Test names state the behavior, not the implementation.
- Tests that need a home directory create a temporary one and clean it
  up; never touch the developer's real `~/.agents-core`.
- Tests disable Git/SSH prompts in their environment so a stray
  credential prompt cannot hang the suite.

## Running tests locally

```bash
cargo test -p agents-core            # one crate
cargo test -p agents-daemon --test integration
cargo test --workspace               # everything
```

- Run the crate you changed first; run the workspace before committing.
- Never re-run a suite another agent already reported green.
- For full-suite confidence, push to CI and check GitHub Actions
  (`.github/workflows/rust.yml`).

## Agent authentication in tests

Agent providers handle their own auth. Do not add auth checks,
environment variable gates, or conditional skips to tests. If auth
fails, report it.

## Debugging with tests

Use the test as your debugging ground:

1. Add temporary logging to the code under test
2. Run the test, observe actual values
3. Trace the flow end-to-end through test output
4. Confirm each assumption with actual output
5. Remove logging when done

The test output is the source of truth, not your reading of the code.

## Design for testability

If code isn't testable, refactor it. Signs:

- You want to reach for a mock
- You can't inject a dependency
- You need to test private internals
- Setup requires too much global state

Aim for deep modules: small interface, deep implementation. Fewer
methods = fewer tests needed, simpler params = simpler setup.

## Two test categories, no others

Every test in this repo lives in exactly one of these shapes:

1. **Unit tests with ports and adapters** — production code receives its
   real-world dependencies (database, HTTP, provider process, clock,
   randomness, filesystem) through a trait. Tests wire an in-memory fake
   colocated with the production module. No mocking frameworks, no
   monkey-patched globals, no fake-server fixtures. If a test needs any
   of those, the production module is missing a port — fix the seam,
   then write the test against a fake adapter.
2. **Real end-to-end tests** — real daemon, real socket, real database
   file, real provider process where the provider is the subject. No
   mocked transport.

Anything in between — tests that mock the module under test, tests that
assert on private state — is slop on its way out.
