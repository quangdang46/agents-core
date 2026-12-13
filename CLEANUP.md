# CLEANUP.md — agents-core

Audit date: 2026-12-11 (phase 2). Method: `git ls-files` inventory
(3,409 tracked files at audit time) + `rg` reference checks across the
repo (imports, `package.json` workspaces, CI workflows, docs links,
scripts). Every DELETE entry names how it was verified. All deletions
below are done on this branch. Git history retains everything — the last
pre-deletion commit is `7fae83ff1`, so any deletion here is recoverable.

## Totals (done)

| Category | Files | Meaning |
| --- | --- | --- |
| DELETE NOW (phase 2) | 418 | Verified unused; deleted |
| Legacy TS tree (phase 2) | 2,649 | Gated delete from the audit; deleted once daemon + SQLite + MCP + CI landed |
| TS CI (`ci.yml`, `ci-paths.yml`) | 2 | Superseded by `.github/workflows/rust.yml` (root workspace `cargo test` now covers the kernel contract tests too) |
| **Deleted in phase 2** | **3,069** | |
| UI deleted in phase 1 | 5,247 | `packages/app`, `packages/desktop`, `packages/website`, etc. |
| **Tracked files now** | **370** | Was 3,409 (340 kept + 30 new Rust/CI files) |

Note: `target/` (960 MB) is untracked local build output, gitignored —
no action. One nested build dir (`crates/agents-store/target/`, 1.1G)
was briefly committed by mistake during phase 2 and removed in a
follow-up commit; `.gitignore` now ignores `**/target/`.
`crates/agents-daemon/`, `crates/agents-mcp/` and `crates/agents-store/`
were untracked phase-2 work at audit time and are now workspace
members — never in any delete list.

## DELETE NOW (418 files, deleted)

### Workflows for deleted UI (6 files)

| Path | Why unused | Verification |
| --- | --- | --- |
| `.github/workflows/android-apk-release.yml` | Builds APK from `packages/app` (`cd packages/app`) | `rg 'cd packages/app'` → 2 hits; `packages/app` deleted |
| `.github/workflows/deploy-app.yml` | Deploys `@agentcore/app` to Cloudflare Pages | file content; workspace deleted |
| `.github/workflows/deploy-website.yml` | Deploys `@agentcore/website`; triggers on `packages/website/**` + `public-docs/**` | file content; workspace deleted |
| `.github/workflows/desktop-packages.yml` | Builds/installs `packages/desktop/release/*.deb/*.rpm` | `rg 'packages/desktop'` → 6 hits; dir deleted |
| `.github/workflows/desktop-release.yml` | `DESKTOP_PACKAGE_PATH: "packages/desktop"` | `rg` → 1 hit + release scripts; dir deleted |
| `.github/workflows/desktop-rollout.yml` | Re-stamps desktop releases (`stamp-rollout.mjs`) | only consumer of desktop release tooling; desktop deleted |

### Nix desktop packaging (1 file)

| Path | Why unused | Verification |
| --- | --- | --- |
| `nix/desktop-package.nix` | Builds the Electron desktop (`paseo-desktop`) | file content; desktop deleted |

### Android-only tooling (1 file)

| Path | Why unused | Verification |
| --- | --- | --- |
| `.mise.toml` | Only sets `ANDROID_HOME` / Android SDK `PATH` for the deleted mobile app | file content; no other vars |

### Brand assets for deleted app/website (19 files)

| Path | Why unused | Verification |
| --- | --- | --- |
| `assets/brand/` | App icons, lockups, marks, font, `build.mjs` / `build-app-icons.mjs` — all for the deleted app/website | `rg -l 'assets/brand\|brand/app-icons\|brand/lockups\|brand/marks\|brand/fonts'` → only matches inside `assets/brand/` itself (0 external references) |

### Plugin UI examples (149 files)

PORTING.md already decided these move to the UI consumer repo (issue #2).
All 21 dirs contain a client entry (`index.client.tsx` / `client/`):
`buttons`, `catppuccin`, `composer-controls`, `diff-watch`, `hosts`,
`inline-thinking`, `linear`, `local-plugin`, `markdown-panel`,
`media-stream`, `modal-ui`, `new-workspace-issues`, `notifications`,
`pdf-panel`, `provider-direct`, `settings`, `sidebar-views`,
`timeline-items`, `translations`, `workspace-layout`,
`workspace-row-badges`. Server-only plugin examples (8 dirs, 32 files)
are NOT here — see "Kept" below.

### UI QA evidence (21 files)

| Path | Why unused | Verification |
| --- | --- | --- |
| `docs/qa-evidence/` | Before/after screenshots + notes for deleted app UI | `rg -l 'qa-evidence'` repo-wide → 0 references |

### Migration history (7 files)

| Path | Why unused | Verification |
| --- | --- | --- |
| `migration/` (6) | Dec 2026 test-baseline snapshot from the Paseo rename; no code or CI reads it | `rg -l 'migration/baseline'` outside `migration/` → only the report below and one link in `docs/paseo-core-boundary.md:4` — that link was fixed when deleting |
| `paseo-core-migration-report.md` (1) | Historical migration report, 2026-12-04–09 | `rg -l 'paseo-core-migration-report'` → only the baseline doc, `rust/README.md:261`, `rust/crates/paseo-core/src/main.rs:11` — those two prose references were fixed when deleting |

### Website content (154 files)

| Path | Why unused | Verification |
| --- | --- | --- |
| `public-docs/` | User-facing docs site content (`hub/`, `sdk/`, `supported-providers/`, `plugins/`, per-page `.zh-CN.md` pairs). Its only publisher was `packages/website` (deleted); `deploy-website.yml` was its only deploy route | `rg -l 'public-docs'` outside `public-docs/` → only TS-era docs links, `skills/paseo-plugin/SKILL.md`, `scripts/ci-workflow.test.mjs`, migration baseline. Not byte-duplicates of `docs/`. **Known cost:** 51 links to `public-docs/` remain in kept docs (see "Known link rot" below); `hub/security.md`, `sdk/` and `supported-providers/` hold unique content, all preserved in git history |

### UI-only docs (24 files)

Each doc's own text names the deleted UI as its subject; none is cited by
PORTING.md as a behaviour source of truth: `design`, `unistyles`,
`expo-router`, `floating-panels`, `hover`, `menus`, `drag-reorder`,
`forms`, `mobile-panels`, `explorer-sidebar`, `mobile-testing`,
`android`, `notifications`, `file-icons`, `markdown-renderer`,
`native-text-selection`, `running-indicators`,
`agent-stream-disclosure`, `browser-capture-harness`, `website-i18n`,
`terminal-rendering`, `keyboard-shortcuts`, `i18n`,
`opencode-global-event-baseline`. The table rows for them were also
removed from `CLAUDE.md`.

### Dead patches (12 files)

Verified via `package-lock.json` dependency analysis: each patched
package is depended on only by deleted workspaces or their transitive
subtrees — `@gorhom/bottom-sheet`, `@gorhom/portal`,
`@legendapp/list`, `@mattermost/react-native-paste-input`,
`expo-modules-core`, `mermaid`, `react-dom`,
`react-native-draggable-flatlist`, `react-native-gesture-handler`,
`react-native-reanimated`, `react-native-svg`,
`react-native-unistyles`.

### Dead scripts (24 files)

`build-apk`, `dev-app.sh`, `dev.ps1` (starts `packages/app` + Expo),
`test-mobile-agent-device.sh`, iOS scripts (`seed-ios-native-cache`,
`paseo-ios-simulator-service.*`), desktop-release scripts
(`macos-xcrun-retry`, `merge-mac-manifest`, `upload-release-assets`,
`validate-desktop-manifests` + tests), `emit-release-env`,
`github-release`, `stamp-rollout` (+test), `sync-fdroid-changelogs`
(+test), `precompress-assets` (+test),
`check-acp-catalog-version-drift.mjs` (its input
`packages/app/src/data/acp-provider-catalog.ts` no longer exists —
broken, not just unused).

### Store screenshots skill (1 file)

| Path | Why unused | Verification |
| --- | --- | --- |
| `.claude/skills/store-screenshots/SKILL.md` | Refreshes App Store / Play screenshots; target `assets/store-screenshots/` already deleted | file content; target dir gone |

## LEGACY TYPESCRIPT TREE (2,649 files, deleted)

Deleted as one operation once the Rust daemon (WebSocket + MCP), SQLite
timeline/queue, interactive providers, and CI landed. These were all live
while the TS runtime lived — verified live at audit time, not dead.

| Path | Files | Role |
| --- | --- | --- |
| `packages/` | 2,394 | Legacy TS runtime: `server` (1,492, daemon), `cli` (300), `protocol` (225), `client` (75), `plugin` (68), `highlight` (45), `relay` (31), `workflows` (21), `agent-hooks` (20), `daemon-control` (19), `configuration` (19), `agent-activity` (15), `process` (11), `pairing` (11), `daemon-files` (11), `auth` (11), `core` (9), `agent-response` (5), `tool-call-parsers` (6) |
| `plugins/` | 172 | Built-in plugins (providers + usage sources) loaded by the TS daemon |
| `scripts/` (remaining 39) | 39 | TS release/dev tooling (incl. `postinstall-patches.mjs`, `ci-workflow.test.mjs`, `changelog-utils.*`, `publish-release-packages.*`, `sync-release-notes-from-changelog.*`, `dev-daemon.sh`, `dev.sh`, `benchmark-terminal-latency.ts`, `measure-relay-latency.ts`, `oxlint/`, `test-support/`). `scripts/prove-relay-prod.mjs` was KEPT (see below) |
| `package.json` + `package-lock.json` | 2 | npm workspace root for the TS tree (1.5 MB lockfile). Note: root `package.json` workspaces still listed 5 deleted dirs, so `npm install` could not succeed even before this deletion |
| `tsconfig.json`, `tsconfig.base.json`, `vitest.config.ts` | 3 | TS compiler / test config |
| `knip.json` | 1 | Unused-export check for TS |
| `.oxlintrc.json`, `.oxfmtrc.json` | 2 | TS lint/format config |
| `paseo.json` | 1 | Worktree dev config: TS daemon + deleted app/desktop/iOS services |
| `flake.nix`, `flake.lock` | 2 | Nix flake: builds TS daemon via `nix/package.nix`, desktop output, Node 22 dev shell |
| `nix/package.nix`, `nix/module.nix`, `nix/npm-deps.hash` | 3 | Nix packaging of the TS daemon + NixOS module (rework for Rust or delete with the tree — deleted) |
| `.dockerignore` | 1 | Docker build context for the TS daemon image |
| `docker/` | 5 | TS daemon Docker image (`base/Dockerfile` packs 19 `@agentcore/*` workspaces), compose example, agents example. A Rust Docker image is a follow-up, not a silent drop |
| `examples/` | 2 | `examples/cli/run.ts` — TS core example |
| `skills/` | 6 | Built-in agent skills (`paseo`, `paseo-advisor`, `paseo-committee`, `paseo-handoff`, `paseo-help`, `paseo-plugin`); server build copied them to `dist/server/skills`. Preserved in git history at `7fae83ff1` as seed data for the skill-sync port (issue #3) |
| `patches/` (remaining 3) | 3 | `@opencode-ai/sdk`, `node-pty`, `react-native` — depended on by kept TS packages, now gone with them |
| `docs/coding-standards.md` | 1 | TS/React type hygiene + React patterns |
| `docs/release.md` | 1 | Release playbook driving the TS release scripts |
| `docs/docker.md` | 1 | Documents `docker/` (TS daemon image) |
| `docs/refactors/session-decomposition-plan.md` | 1 | Refactor plan for TS `packages/server/src/server/session.ts` |
| `.agents/skills/release-beta/`, `.agents/skills/release-stable/`, `.claude/skills/release-beta/`, `.claude/skills/release-stable/` | 4 | Release skills; follow `docs/release.md` end-to-end |
| `.github/workflows/deploy-relay.yml` | 1 | Deploys TS relay worker (`packages/relay`, `wrangler deploy`); relay is an issue #2 follow-up transport — the workflow died with its target, a Rust relay deploy is a follow-up |
| `.github/workflows/docker.yml` | 1 | Builds/publishes the TS daemon Docker image — died with its target |
| `.github/workflows/release-notes-sync.yml` | 1 | Syncs `CHANGELOG.md` → GitHub releases via TS scripts |
| `.github/workflows/nix.yml`, `.github/workflows/nix-update-hash.yml` | 2 | Nix CI for the TS daemon packaging |

Also deleted with the tree (superseded, not in the audit's gated count):
`.github/workflows/ci.yml` + `.github/ci-paths.yml` — all remaining jobs
were TS (`server-tests-*`, `cli-tests-*`, `quality`, `typecheck`,
`app-tests`, `desktop-tests-*`, `playwright-*`); the `rust-tests` job is
superseded by `.github/workflows/rust.yml`, whose `cargo test --workspace`
now covers the kernel contract tests too.

## Root-file cleanups (done, not counted above)

- `CLAUDE.md` (+ `AGENTS.md` symlink): Rust-first rewrite — Cargo
  workspace map, cargo quick start, cargo critical rules, platform-gating
  section removed, deleted-docs rows removed from the docs table.
- `.gitignore`: pruned to Rust (removed node_modules, dist, Expo,
  Playwright, Vercel, `packages/*` entries).
- `.tool-versions`: pruned to `rust 1.100.1` (was rust 1.85.1 + nodejs +
  java + android-sdk).
- `lefthook.yml`: repurposed from npm format/lint/typecheck to
  `cargo fmt --check` on staged `crates/**/*.rs`.
- `docs/product.md`: opening rewritten for the headless core.
- `docs/development.md`: header note — the npm/Expo/Electron commands
  below are historical; Rust workflow is in `CLAUDE.md`.
- `CONTRIBUTING.md`: links updated to `quangdang46/agents-core`;
  paseo.sh plugin/SDK links and the deleted `docs/design.md` reference
  removed; QA evidence now means `cargo test --workspace`.
- `docs/paseo-core-boundary.md`, `rust/README.md`,
  `rust/crates/paseo-core/src/main.rs`: prose references to the deleted
  migration snapshot/report fixed.
- Rust-side dead code: removed `crates/agents-cli/src/main.rs`
  `_unused_provider_mock()` (the one dead function the audit found) and
  its now-unused import. No unused workspace deps remain.

## Kept (resolutions for the audit's KEEP-UNCERTAIN items)

| Path | Files | Decision |
| --- | --- | --- |
| Server-only plugin examples (`agent-configuration`, `agent-tools`, `lifecycle-actions`, `lifecycle-logger`, `provider-acp-transformer`, `tunnel-provider`, `worktree-placement`, `worktrunk`) | 32 | KEPT as reference in phase 2; DELETED in the plugin-runtime PR (issue #2) once decision B made the TypeScript plugin API deliberately incompatible — replaced by `plugin-examples/echo-python` |
| `CHANGELOG.md` + `CHANGELOG.zh-CN.md` | 2 | Upstream Paseo release history (829 KB); DELETED 2026-12-13 by owner decision during docs cleanup. Apache-2.0 attribution stays in `LICENSE`/`NOTICE` |
| `docs/product.md` | 1 | KEPT, opening rewritten for the headless core |
| `docs/testing.md` | 1 | KEPT; rewritten for `cargo test` in phase 3 |
| `lefthook.yml` | 1 | KEPT, repurposed for `cargo fmt --check` |
| `.tool-versions` | 1 | KEPT, pruned to the correct Rust pin |
| `scripts/prove-relay-prod.mjs` | 1 | KEPT in phase 2; DELETED in phase 3 — imports `playwright`, which no manifest provides anymore, so it is unrunnable |

## Phase 3 (2026-12-12, branch `feat/daemon-auth`)

Docs cleanup: all 51 `public-docs/` links and every `packages/` reference
in `docs/` are gone (rg-verified 0/0, no dead relative `.md` links).
Deleted 7 docs that described only deleted UI/TS surfaces
(`agent-stream-performance`, `terminal-performance`, `terminal-worker`,
`terminal-activity`, `paseo-core-boundary`, `protocol-validation`,
`ad-hoc-daemon-testing`); rewrote architecture/development/glossary/
providers/forge-providers/protocol-compatibility/qa/testing for the
Rust core; not-ported design docs carry explicit status banners.

Clean audit (verified with rg + cargo check on both workspaces):
- Deleted: `rust/crates/paseo-core-protocol/index.d.ts` (0 bytes),
  `.gitguardian.yaml` (all paths pointed at deleted TS tests),
  `.github/FUNDING.yml` (upstream author's handle only).
- Deleted the dead Node-API surface: `napi_bindings.rs` (4,361 lines),
  protocol `package.json` + `build.rs`, `napi`/`napi-derive` optional
  deps and feature gate, `cdylib` crate-type, and
  `agent_history_search.rs` (referenced only by the napi bindings).
  The TS consumer was deleted in phase 2; no CI job built the addon.
- Deleted the `paseo-core` skeleton crate (printed "runtime not
  implemented yet", no consumer) and with it the duplicate second
  workspace `rust/Cargo.toml` + `rust/Cargo.lock`. The kernel crate
  remains a root-workspace member via path dependency.
- Deleted `scripts/prove-relay-prod.mjs` (unrunnable, see above).
- Removed unused dependencies: `serde`+`tempfile` (agents-mcp),
  `serde`+`thiserror` (agents-providers), `serde` (agents-store).
- Pruned stale `.gitignore` entries (`*.node`, `coverage/`, `.serena/`,
  `*.heapsnapshot`, `.claude/*`, `/cli-client-id`).
- CI: `rust.yml` path filters now include `rust/**` (kernel-only
  changes trigger CI) and fmt is scoped to the new crates.
- Kept, uncertain: server-only plugin examples (32 files, plugin-API
  spec pending the plugin-runtime decision), `MIGRATION_POLICY.md`
  and `rust/README.md` (stale prose, rewrite pending), GitHub issue/PR
  templates (TS-era content, rewrite pending), kernel dead-code
  warnings in spec modules (kept as contract spec).
- Kernel-split completion cleanup (issue #4): after the last domain
  split, `paseo-core-protocol` contains only `lib.rs` re-exports of
  the `agents-kernel-*` crates plus contract tests. Removed its
  unused `rusqlite` (bundled SQLite) and `serde` dependencies
  (verified: no `rusqlite`/`serde::` use in its lib or tests;
  `serde_json` moved to dev-dependencies) and nine unused
  `agents-kernel-*` entries from root `[workspace.dependencies]`
  (verified: no member crate references them via `workspace = true`;
  cargo warned `unused workspace dependency` for each).
- Removed unused `serde` dependencies from eight kernel crates
  (`agents-activity`, `-cli`, `-compat`, `-config`, `-host`,
  `-identity`, `-media`, `-store`; verified: no `serde::` or derive
  use in their sources, only `serde_json`). Fixed stale docs that
  still claimed forge clients / plugin runtime / connected hosts were
  not ported (README, glossary, rpc-namespacing, architecture,
  `forge.rs` module doc).
- Converged exact duplicates: plugin-id validation (agents-plugins
  copy deleted), plugin permission list (single source in
  agents-host), skills-controller config save (kernel atomic
  write instead of fixed temp name). Removed the ninth unused
  `serde` dep (agents-session), a duplicate
  tokio-tungstenite dev-dependency in agents-daemon, and dead
  .gitignore comment remnants.
- Deleted dead duplicate helpers in `agents-core` with no caller
  outside their own unit tests (verified by `git grep` across all
  crates): `DaemonPermission` (stale incomplete permission list;
  the single source is `agents-host`), `PermissionDecision`
  + `UnattendedPermissionPolicy` (invented decide() policy; the
  contract-tested TS port is
  `agents-tools::unattended_permission_policy`),
  `ModePrivilege` + `classify_mode_privilege` (simplified copy;
  contract-tested rank classification is
  `agents-agent-model::create_agent_mode`), `TaskNode` +
  `TaskGraph` (contract-tested helpers are
  `agents-tasks::task_graph`), and the timeline
  `AgentStreamCoalescer` copy (contract-tested port is
  `agents-activity::agent_stream_coalescer`). Their seven
  self-only unit tests were deleted with them; the kernel contract
  tests covering the real TS semantics are unchanged.
- Deleted five dead private helpers in
  `agents-workspace::workspace_script_runtime_store`
  (`entries`, `entries_or_empty`, `by_ws`, `set_entry_obj`,
  `remove_entry_obj`) with no caller in the file, plus their
  now-unused `Map`/`BTreeMap` imports. The public contract surface
  of the module is unchanged.
- Deleted seven dead napi-seam helpers with zero callers repo-wide
  (verified by grep across crates/docs, contract tests included):
  `parse_host_target_json`, `local_listen_of_host_target_json`,
  `_parse_offer_check` (agents-host), `ssh_transport_target_json`
  (agents-host), `find_closing_brace_at`, `match_class_str`,
  `sanitize_for_test_only` (agents-text). Each was a thin wrapper
  over a live function that remains.
