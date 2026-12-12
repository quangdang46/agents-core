# Paseo Core — Migration Policy

## Objective

Extract Paseo into a headless, independent Agent Runtime while preserving all existing non-UI behavior.

This document is the binding contract for the `paseo-core` branch. Every migration step must be verifiable against it.

## Non-Negotiable Rules

1. Preserve all existing Core unit tests.
2. Preserve all existing integration tests.
3. Preserve provider and agent behavior.
4. Only UI-specific tests may be removed.
5. Path and import changes are allowed.
6. Test configuration changes are allowed when required by package migration.
7. No business logic changes solely to make tests pass.
8. No weakening of assertions or coverage requirements.
9. No hiding failures through skipped tests, mocks, or altered expectations.
10. Every deleted or modified test must have an explicit justification.
11. Do not modify implementation just to make a test pass unless the test is proven to assert behavior that no longer exists.

## Test Preservation Matrix

| Test kind             | Rule              |
| --------------------- | ----------------- |
| Core unit tests       | Must be preserved |
| Agent tests           | Must be preserved |
| Provider tests        | Must be preserved |
| Session tests         | Must be preserved |
| Event tests           | Must be preserved |
| Workspace tests       | Must be preserved |
| Integration tests     | Preserved         |
| UI component tests    | May be removed    |
| UI interaction tests  | May be removed    |
| UI rendering tests    | May be removed    |
| UI-specific E2E tests | May be removed    |

Note: a test that touches UI but actually asserts API or business logic must be kept, or rewritten as a UI-independent test.

## Permitted Changes

Only four categories of change are allowed during extraction:

**A. Remove UI** — delete UI packages, UI dependencies, UI-specific configuration, UI-only tests.

**B. Path migration** — e.g. `packages/server/src/agent/` → `packages/core/src/agents/`. Updating imports and test references is allowed when only paths change.

**C. Dependency decoupling** — if Core imports from a UI package, extract the needed contract/logic out of the UI. Never delete Core functionality because it currently lives in a UI package.

**D. Configuration migration** — workspace config, TypeScript paths, Vitest config, package exports, build scripts, test discovery paths.

## Forbidden During Extraction

- Deleting a Core unit test because it fails.
- Changing expected results to make a test pass.
- Adding mocks to hide a regression.
- `skip` / `.only` to dodge failures.
- Business logic changes unrelated to migration.
- Lowering coverage requirements to legitimize test removal.
- Rewriting tests against the new implementation before proving the old behavior was wrong.

## Required Migration Workflow

Every migration step follows this loop:

1. **Baseline** — run the full unit + integration suites before migrating. Record pass/fail counts, coverage, and the list of already-failing tests.
2. **Classify** — classify every test as Core / Infrastructure / UI / Mixed.
3. **Migrate** — move only the code, dependencies, and configuration required.
4. **Validate** — rerun the same suite and diff against baseline.
5. **Review** — audit every deleted, modified, or path-changed test. Each change needs an explicit justification.

Example gate:

```text
BASELINE
  Core tests:       850 passed
  UI tests:         220 passed
  Integration:     120 passed

AFTER MIGRATION
  Core tests:       850 passed
  Integration:     120 passed
  UI tests:         Removed

RESULT
  Core regression: 0
  Unexpected skips: 0
  Unexpected deletions: 0
```

## Test Failure Triage

When a test fails after migration, classify the cause before touching anything:

| Cause                                | Fix                        |
| ------------------------------------ | -------------------------- |
| Wrong import path                    | Fix the path               |
| Missing dependency                   | Fix the dependency graph   |
| Wrong test configuration             | Fix configuration          |
| Leftover UI dependency               | Decouple the dependency    |
| Core behavior changed                | Restore the behavior       |
| Test was already failing at baseline | Record as baseline failure |
| Test is genuinely UI-specific        | Permitted removal          |

Never assume a failing test is an outdated test.

## Acceptance Criteria

- All baseline Core tests remain passing.
- All baseline integration tests remain passing.
- No unexplained test deletions.
- No unexplained assertion changes.
- No UI dependencies in Core packages.
- No unintended business logic changes.

## Failure Policy

If an existing Core test fails after migration, investigate and fix the migration — or restore the original behavior. Do not modify the test merely to obtain a passing result.

## Long-Term Compatibility

This policy also applies to subsequent TypeScript-to-Rust incremental migrations. Rust implementations must preserve the established behavioral contracts and pass equivalent contract tests.

### Rust Port Rules

- **Cargo workspace layout**: Rust code lives in a `crates/` directory at the repo root — a Cargo workspace with one crate per ported module/domain (e.g. `crates/timeline-projection`, `crates/agent-stream-coalescer`). Never a single monolithic crate.
- **One unit at a time**: port a single module, prove it (build → diff → shadow → gate), then move to the next. No parallel porting of multiple units.
- **Stability over speed**: Rust does not need to "understand" the whole problem upfront. Each crate must be independently correct and verifiable before the next starts.
- **Tests are immutable**: the same rules as above apply — never change or weaken a test to make a Rust port pass. Contract tests run against both the TypeScript and Rust implementations; divergence is a bug in the port, not the test.
- **Gate before adoption**: a Rust implementation may only replace the TypeScript path after the rust-anything loop passes (analyze → bridge → record → port → build → diff → shadow → gate). Until then TS remains the source of truth.
