# Cleanup record

What was deleted as unused, and the rule for deleting more.
Condensed 2026-12-13; the per-file audit tables were dropped.

## Rule

Verify every candidate is truly unused before deleting it
(reference checks across code, manifests, CI and docs), delete
one unit at a time, and record the deletion here. Tests are
evidence: a test may only be deleted with an explicit written
justification (for example, it tested only a deleted duplicate
whose real semantics are covered by contract tests).

Note on recoverability: deletions made before the 2026-12-12
snapshot are **not** recoverable from this repository — the
legacy repository that held that history was deleted by the
owner. Unique deleted content (old `public-docs/`, bundled
skills seed texts) is gone unless the owner kept a copy.

## Totals

- Phase 1 (UI removal): 5,247 files (app, desktop, website,
  Expo/Electron packages, store assets).
- Phase 2 (TS tree + verified-unused): 3,069 files (418
  verified-unused + 2,651 legacy TypeScript-tree files).
  Tracked files went 3,409 → 370 at that point; the tree has
  since grown back to ~397 tracked files of Rust and docs.
- Later units: dead napi surface (4,361 lines), dead duplicate
  helpers in `agents-core` and leaf crates (each verified
  zero-caller, self-only tests justified), TS plugin examples
  (replaced by `plugin-examples/echo-python`), stale docs and
  templates rewritten for the headless core.

## 2026-12-13 docs cleanup

- `CHANGELOG.md` + `CHANGELOG.zh-CN.md` deleted: 829 KB of
  upstream Paseo release history, owner decision. Apache-2.0
  attribution stays in `LICENSE`/`NOTICE`; deleting the
  changelog does not affect it.
- `PORTING_STATUS.md`, `PORTING.md` and this file condensed
  from historical logs to current facts; blockers, decisions
  and license notes preserved.
