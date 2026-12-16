# Remaining work

Resumed 2026-12-16; loop 29 stacked on main `ed46da5`.
Check this file and `PORTING_STATUS.md` before re-auditing
from scratch.

## Current state

- Loop 29 (2026-12-16, stacked on main `ed46da5`): plugin
  config typo fail-closed (no silent grant-all), git plugin
  resolve off-executor + checkout redirect/symlink
  containment; OpenCode env-template Unauthorized warning;
  daemon admission (limiter split, legacy password migration,
  pre-auth bounds, virtual nested admission, loopback unify);
  host-link channel LRU/close-signal/pin-race/SSH strict,
  routed archive `workspace.manage`, host URL query
  reject/redact, workspace.create validate-before-side-effect;
  plugin pre-init callback gate, pending/tunnel caps,
  worktree result path validation, forge host normalize +
  stderr redact; explicit `plugin.reload` RPC+CLI
  (`daemon.manage`, logs preserved); dogfood lifecycle
  (Claude folded-steer settle bound + stderr surfacing,
  OpenCode serve respawn on death + shutdown kill, persisted
  agent permission/prompt truth, stop interrupted truth,
  provider-name errors, WS idle docs); `host update` CLI,
  MCP schedule conditional schema + concurrent stdio,
  discovery warnings, pid lock fail-closed, smoke readiness
  poll, tunnel/worktree example bounds, de-Paseo strings;
  Claude crash-resume stale `num_turns: 0` result (pending
  background task at kill -9) no longer swallows the first
  prompt or lags later turns by one.
  Tests 1099 passed / 0 failed / 2 ignored at stack head.
  Real dogfood: plugin reload, host update, MCP schedule,
  tunnel example, smoke, and OpenCode file-edit/serve-death
  respawn/shutdown-orphan via mock upstream (dummy keys)
  PASS; Claude crash-resume retest PASS with real key
  (env-only, model `xxx`); broader real-key provider retest
  still owed.
- Loop 28 (2026-12-15, stacked on main `7cf8828`):
  crash/corrupt honesty — schedule claim-wedge reclaim +
  interrupted-run repair, sqlite corrupt fail-closed/frozen
  queue persistence, daemon bind-before-Primary, legacy db
  migration fail-closed, state-write/schedule-prompt caps,
  identity/config refuse-on-corrupt, plugin clone staging
  sweep + stale index.lock recovery. Part 2 (concurrent
  CLI+daemon/config typos, long-turn/tool-flood/provider
  death): raced CLI label transaction no longer freezes
  daemon workspace writes (external freeze self-clears);
  Claude interrupt grace deadline kills a wedged child and
  settles canceled; provider stdin sends have a no-progress
  deadline and request timeouts never drop mid-frame;
  near-miss provider config keys diagnose instead of
  silently ignoring; empty `--home`/`--daemon-url`/`--host`
  are usage errors; whole-file config save serializes on
  the patch flock; plugin write timeout kills instead of
  reusing a partial frame. Part 3 (remaining audit P1/P2
  non-owner bugs): dead cached provider sessions
  (Codex/ACP/Pi/OpenCode/MSP) evicted and respawned next
  turn, child killed on stdout EOF; interrupt/cancel never
  reuses a live turn (ACP cancel grace starts before notify
  and expiry kills, Codex/Pi stale completions cannot settle
  the next turn, Codex pre-acceptance interrupt honoured,
  interrupt settles canceled not error); transport
  respond/notify detached so inline answers cannot
  self-deadlock behind a large stdin write; stderr drain
  survives invalid UTF-8, CLI one-shot wait bounded and
  cancelable after stdout EOF, grandchild stderr tail
  bounded; stale pending permissions cleared/denied at turn
  end, ACP unknown server request answered -32601, OpenCode
  empty-id permission denied; config patch honesty
  (near-miss keys in known sections rejected incl.
  `plugins.<id>.permission`, far-unknown stored-no-consumer
  never applied/restart-required, live-reload `get`
  classification, concurrent patch lock, `agents: null`
  reloads providers); CLI routing TOCTOU is an error not a
  panic, legacy pid contender cannot overwrite the holder
  record, MCP secondary reloads state before
  list/send/cancel/archive; OpenCode cumulative slicing
  cannot panic on replacement text, Claude steer count
  resets per turn. Tests 1089 passed / 0 failed /
  2 ignored measured at stack head. Real dogfood for
  parts 1-2: Claude Code, Codex, OpenCode, and Pi via the
  custom provider (model `xxx`) all exact-reply PASS;
  part 3 provider paths are unit/mock-proven only so far -
  real-provider dogfood still to run before claiming them
  proven. Loops 26-27
  shipped docs/CLI/MCP/plugin drift fixes (1053 tests).
- 36 crates under root `crates/`, full Rust, 0 TS/JS, no `target/`
  committed or left on disk.
- Tests: 1099 passed / 0 failed / 2 ignored (measured, loop 29 stack).
  Contract tests: 410 passed / 2 ignored (measured loop 10).
  Clippy workspace 0 at last full run; clippy is advisory in CI,
  not a required gate (owner decision below).
- Providers proven live end-to-end: Codex AppServer, Claude Code
  interactive, OpenCode serve, Pi RPC, ACP generic, custom
  `extends` providers, mock. Dogfooded: daemon auth/pairing,
  MCP, plugins, skills, forge, hosts, schedule execution,
  workspace/worktree, fork/rewind, provider-switch, idempotency,
  CLI-through-daemon routing.
- Plugin examples suite in `plugin-examples/` (reference-python
  full-feature, webhook-notify, auto-check, git-tools,
  usage-quota, provider-template, worktree-git, notify-shell,
  echo-python minimal) plus `agents plugin validate|init`.
- De-Paseo done for internal names: crate `agents-protocol`,
  `AGENTS_CORE_*` env primary, `agents-core.db`/`.pid`,
  `agents-plugin.json`, `agents.*` labels/wire — all with legacy
  `paseo` aliases read/migrated. Remaining `paseo` grep is
  mostly contract-test wire fixtures, compat-alias code, and
  LICENSE/NOTICE origin attribution (kept deliberately,
  Apache-2.0; maintainer quangdang46, origin source Paseo).
- Open issues: #1 provider proof, #3 connected hosts/relay,
  #4 kernel split/converge remainder.
- Loop 24 was cancelled before producing any branch; its
  residual list is the first section below. Nothing from loop 24
  is half-applied: tree was clean on `main` when paused.

## Next implementable units (no owner decision needed)

From loop 23 residual audit, in roughly this order:

1. `workspace.create` gate vs permissions table — needs owner
   confirmation of intent before changing (see below).
2. Plugin reload (config/manifest re-read); boot-fail entries
   are now visible/retryable (loop 27), source re-resolve on
   restart still open.
3. Connected-host producer enforcement for host.update/remove
   (documented known gap loop 27; owner-confirm intent).
4. Continue new-angle audits (docs-vs-code, security, dogfood)
   and ship any real non-owner unit found; one unit per PR.
   Loop 27 closed the docs/CLI/MCP/plugin drift list
   (1053 tests, real plugin/MCP/CLI/Claude check).

## Owner / design decisions (do not invent)

Summarized to maintainer 2026-12-13, still open:

- Relay/registry hosting and enrollment wire (#3); current
  direct/SSH/`wss://` paths work, relay flag stored fail-closed.
  Default `*.paseo.sh` URLs stay until own hosting exists.
- Plugin registry protocol/hosting/trust; directory/git install
  works. Contributed-provider lifecycle/registry integration
  (operator surface only today).
- GitLab/Gitea polling shape and account budget (GitHub batched
  GraphQL polling with budget guard exists).
- Forge `glab`/`tea` explicit-host pinning and GHES/self-hosted
  probe/pin — need authenticated CLIs; explicit hosts fail
  closed except github.com pin (mock-proven). Gitea facts
  actionRuns wire/dedup shape.
- Private-CA/self-signed `wss://` and SPKI/challenge-response
  credential-before-pin. Current: rustls WebPKI, no accept-any.
  Relay E2EE prologue `paseo-relay-e2ee/1` stays unless version
  bump with dual-accept.
- Git wildcard filter/textconv/merge-driver override scope,
  LFS/git-crypt impact acceptance.
- Timeline retention, agent/workspace caps, plugin clone disk
  cap, mirror RAM policy, schedule count cap / everyMs floor,
  queue cap value, grandfathered queue pagination.
- File observation macOS/Windows native, canary design,
  setup-timeout ladder, 250k cap. Linux inotify/health landed.
- Stall/total-turn deadline values.
- Clippy as required CI gate (recommended yes; currently 0).
- Release channel (prebuilt binaries / crates.io / image /
  source-only), Discord link.
- `agents-protocol` fmt exclusion permanence, dead public
  wrappers / CoreConfig gates wire-vs-remove, deeper trim of
  the four large contract docs.
- File logging `log.file` rotation/retention.
- Error/exit-code taxonomy compatibility (CLI/daemon/MCP).
- Fork handoff-seed/checkpoint, attachment storage/capability,
  workspace icon upload format/caps.
- `workspace.create` permission gate intent (above).

## External blockers

- Muse MSP live proof (#1): installer returned 403 from the
  build VM and it requires a Meta account login. Catalog/library
  only until then.
- Authenticated `glab`/`tea`/GHES proof needs real accounts.

## Deliberately not ported

- Terminal/PTY execution and browser-tab tools (UI concerns;
  pure helpers live in leaf crates).
- Bundled skills content is operator-supplied
  (`AGENTS_SKILLS_SOURCE`); old Paseo skill texts not re-shipped.
- Plugin limits are honest, not bugs: tools are operator-only
  (agents/MCP do not see them), hooks are
  `agent.state`/`agent.removed`/`agent.attention` only (no
  prompt/finish hook), notifications fan out to daemon sessions
  (not OS notifications), contributed providers are operator
  surface (no agent lifecycle/streaming), no timer API,
  settings object capped at 64KiB.

## Working rules when resuming

- Read `MIGRATION_POLICY.md`, `CLAUDE.md`, `PORTING_STATUS.md`
  and this file first. One unit at a time; parallel agents only
  for read-only audit/docs/dogfood.
- Tests are immutable evidence: never weaken/skip/mock to get
  green; contract divergence is a bug in the port. Justify any
  test change in the PR.
- Ship each unit as its own PR into `main`; read CI checks for
  the exact new head before merging (config/example-only PRs may
  not trigger rust CI — read the checks that did run, e.g.
  GitGuardian, then merge). Delete PR branches; remote ends
  with only `main`.
- Never write close/fix/resolve near an issue number in a
  PR/commit body (GitHub auto-closes even when negated); plain
  `Refs #N` only. Keep #1/#3/#4 open while slices remain.
- `cargo fmt` scoped to touched crates; verify fmt `--check` on
  all touched crates. Clean `target/` regularly; never commit it.
- Secrets only via environment, never in files, logs, commits,
  or PRs. Provider dogfood endpoint/model are in maintainer
  notes, not in the repo.
- If a ship run is interrupted, verify which PRs actually merged
  before resuming the remainder; never re-ship blindly.
- Report in Vietnamese, brief milestones with test counts and CI
  state; name unproven paths as unproven.
