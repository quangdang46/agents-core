# Remaining work

Updated 2026-12-27; main is `0a00e3e` (loop 79 merged PR #952-#960) and loop 80 is stacked on it. Check this file and `PORTING_STATUS.md` before re-auditing
from scratch.

## Current state

- Loop 80 (2026-12-27, 9 units + docs, stacked on main `0a00e3e`;
  loop 79 merged PR #952-#960): steer admission/promote capture
  (run generation, active turn id) at the running snapshot and
  recheck it (plus generation on promote) immediately before the
  provider steer, a mismatch leaving the row queued on the
  admitted path instead of steering a successor turn; a common
  SteerGate (Idle/Setup/Active/Closing) phases OpenCode/Claude/Pi
  steer (setup/cancelled/closed/dead refuse, gate held across
  check+wire and Claude's pending-steer swap vs result settle,
  settle/interrupt/close flip through the gate) and MSP steer
  refuses cancelled/closed with a `started`/unknown disposition
  logged and its native turn id adopted, not treated as cleanly
  steered; Codex/Pi rewind refuses a batch-joined component
  target instead of falling back to a unique later match, and
  the Codex resolver is borrowed on the thread/read value
  (streaming concat equality, borrowed turn id, shared borrowed
  fork verification, over-cap matched id refuses); three
  deflakes (aborted dispatch waits for provider run entry,
  jsonrpc pending cap filled directly with a small-N abort
  drain, config flock/subprocess/git-limiter tests on 30s
  deadlines with queued proofs and bounded mpsc joins);
  provider-selection echoes (thinking/ACP/Claude/mock/MSP/
  OpenCode model/mode, mcpServers name) join through
  bound_echo_key(s) with ACP advertised-value membership
  borrowed under the lock, registry diagnostics are
  bound/sanitized centrally (provider/error/label/description)
  with borrowed HashSet dedup for catalog ids and missing-env
  names and bounded typo/inert/default/extends listings; CLI
  display_field and plugin log_field render through a borrowed
  capped SanitizedLogField sink (no clone-before-cap),
  display_list takes borrowed items into one string, and
  provider doctor missingEnv renders through display_list.
  Tests 2278 passed /
  0 failed / 2 ignored measured full workspace at head; fmt CI
  35-crate list clean every branch, clippy clean on touched
  crates each unit and workspace all-targets at head. Real
  4-provider gate PASS on code head `55e6a75` (Claude Code,
  Codex, OpenCode, Pi via OpenRouter
  `recursive/flint-v1.1:free`, exact GATE80-*-OK files,
  exit 0, error null).
  Backlog: JSONL wholeTurns window (owner confirmation),
  registry scan cap (owner over-cap call), owner list
  otherwise unchanged.
- Loop 79 (2026-12-26, 8 units + docs, stacked on main `6bde0b4`;
  loop 78 merged PR #943-#951): plugin lifecycle/stdin queue tests
  condition-wait on cfg(test) waiter counters instead of fixed
  sleeps, and wedged lifecycle awaits fail fast on deadlines with
  grandchild-pid death waits instead of negative sleeps; an
  interrupt landing during provider setup settles canceled with the
  prompt never sent (per-session interrupt epoch rechecked after
  setup in Claude/Codex/OpenCode/ACP/MSP/Pi, idle interrupt does not
  cancel the next turn); the turn gate admits FIFO by ticket and
  wakes on notify instead of a 25ms poll; config path collection
  charges its budget before retaining a path, not at join; config
  patches merge in place into the reloaded document with dirtiness
  from the merge, no whole-document clone or compare;
  providerOptions merge recurses in place (owned twin moves entries,
  core adapter moves its owned maps) and known-values echoes (ACP
  advertised values and offered permission options, core
  validate_known_mode, common validate_mode) join through
  bound_echo_keys/bound_echo_key, small lists unchanged; CLI
  display_list caps at 64 items plus an 'and N more' marker and the
  config redaction-sentinel check carries its path as a borrowed
  segment stack joined only on error. Tests 2271 passed /
  0 failed / 2 ignored measured full workspace at head; fmt CI 35-crate
  list clean every branch, clippy clean on touched crates each unit.
  Backlog: steer TOCTOU (opencode/pi/msp/claude), codex rewind
  borrowed, hanging agents_core subprocess / config flock, JSONL
  wholeTurns window (owner confirmation), registry scan cap (owner
  over-cap call), owner list otherwise unchanged.
- Loop 78 (2026-12-26, 8 units + docs, stacked on main
  `af3b04b` PR #942; loop 77 merged PR #933-#940 and docs
  #942): single-workspace lookup instead of cloning the
  workspace listing; plugin declaration-error and
  tool-argument error name echoes capped/bounded;
  canonical config patches borrowed instead of cloned;
  provider override ids selected capped without a full
  sort (the loop 77 select_nth backlog); plugin tests wait
  on observable state instead of fixed sleeps; an
  always-on `finish_notices_settled` counter (RAII guard
  in the notify spawn, public accessor) lets the
  finish-notice negative tests baseline-wait for
  settlement instead of sleeping; status-doc
  present-tense tails refreshed to loop 77 merged/main
  `af3b04b` with REMAINING.md/PORTING_STATUS.md added to
  the Rust CI path triggers and a drift guard forbidding
  the stale tail markers. Tests 2251 passed /
  0 failed / 2 ignored measured full workspace at head;
  fmt CI 35-crate list clean every branch, clippy
  `--workspace --all-targets -D warnings` clean at head.
  Backlog: plugins waiter gauge,
  turn-gate waiters, config in-place merge, JSONL
  wholeTurns window (owner confirmation), registry scan
  cap (owner over-cap call), owner list otherwise
  unchanged.
- Loop 77 (2026-12-26, 8 units + docs, stacked on main
  `649578e` PR #932; loop 76 merged PR #924-#932):
  workspace labels.set dedupes with a borrowed HashSet
  in the RPC and a key-to-display HashMap in core
  (error precedence and order preserved, no quadratic
  pair scan or per-name catalog key recomputation);
  password-set and hello password candidates pre-cap
  borrowed by length (env exact length, else 72-byte
  bcrypt bound) with missing/wrong-type/managed_by_env/
  oversize/current-required/limiter-then-incorrect
  precedence and failure recording preserved; RPC id
  fields (agent/workspace/schedule/registration/
  message/plugin and kin) cap borrowed at 256 bytes via
  req_str_capped, provider/mode at the 8 KiB core bound,
  pairing code at its existing 4096; forge gate
  validates borrowed and forge handlers cap repo/host/
  title/body/comment/method/cwd at the forge constants;
  SQLite unknown-type rows warn sanitized once plus an
  aggregate summary, mirroring JSONL; ACP config-option
  flatten charges the retained budget before cloning
  (retained set/order preserved, over-budget valid
  entries still count toward 512) and caps visited
  entries at 8192; CLI display_field caps at 8192 bytes
  plus truncation marker (display_text uncapped) and
  plugin install/hook eprintln and error echoes
  sanitize untrusted ids/refs/paths/keys; Rust CI
  triggers on README/SECURITY/PORTING with a guard test,
  and manifest requirements parse borrowed, trimmed and
  capped at 256 bytes, unknown keys refused without
  echo, ranges still not enforced. Tests 2247 passed /
  0 failed / 2 ignored measured full workspace at code
  head `75addf6` before docs; fmt CI 35-crate list clean
  every branch, clippy `--workspace --all-targets
  -D warnings` clean at head.
  Backlog: provider
  overrides select_nth, JSONL wholeTurns window (owner
  confirmation), registry scan cap (owner), remaining
  provider/daemon sleep clusters, owner list unchanged.
- Loop 76 (2026-12-26, 8 units + docs, stacked on main
  `8823a71` PR #923; loop 75 merged PR #915-#923):
  hostname pattern list bounded (256 entries, 253 bytes
  each) with borrowed HashSet dedupe and Cow normalize on
  the per-handshake path; daemon abort/flock tests
  condition-wait on cfg(test) detached-commit
  waiter/claim/finished counters (per-context, claim hook
  on the commit gate) instead of fixed sleeps and settle
  windows; provider interrupt/steer/abort tests
  condition-wait on turn-active plus mock markers where
  write ordering matters; pi/claude abort-mid-write tests
  wait on writes_started counters; flood/idle tests wait
  on the bounded queue actually filling (incoming/lines
  length), reader-death generation, and wakeup backlog
  length; negative wire assertions order on sentinels
  (sequential recording/squatter servers, echo-before-
  response mock logs, daemon notification entered
  counter); integration negatives order on server.info
  and sentinel prompts; SECURITY.md documents the
  hostname/origin allowlist caps (rpc-index 102 methods,
  MCP 25 serverId tools, plugin timeouts verified
  unchanged). Tests 2239 passed / 0 failed / 2 ignored
  measured full workspace at code head `c564e83` before
  docs; fmt CI 35-crate list clean every branch, clippy
  `--workspace --all-targets -D warnings` clean at head.
  Backlog: JSONL wholeTurns window (owner confirmation),
  registry scan cap (owner), remaining provider/daemon
  sleep clusters outside these units, owner list
  unchanged.
- Loop 75 (2026-12-26, 8 units + docs, stacked on main
  `b11a9bc` PR #914; loop 74 merged PR #906-#914):
  move-not-clone sweep — host `host.settings.set` moves
  params/settings out of the frame (`Map::remove`) with a
  borrowed 64 KiB pre-cap (exact -32602) and the write
  returning settings for the echo; routed MCP calls take
  `&mut args` and move large string fields into forwarded
  params (validators borrowed first, small fields stay);
  initial settings resolve from a source-only entry clone,
  reload takes the fresh entry/settings, seeding caps
  borrowed before cloning and clears the seed once a
  stored value wins (stored-wins over-cap starts
  preserved); initialize declarations measure with the
  capped counting walk (early abort, no key clones) and
  deserialize entries/worktree borrowed; MCP config args
  deserialize borrowed, routed options take/extend,
  schedule target takes its large fields with exact
  errors preserved; `plugin.list` measures a borrowed
  info view against the remaining BoundedRows budget
  before materializing a row, usage listing borrows ids;
  auth flock tests condition-wait on gated-store entries
  plus try_lock (guarded/password/server_info), provider
  tests condition-wait jsonrpc writes, transport waiters,
  claude close-queued running, and process marker-cancel.
  Tests 2236 passed / 0 failed / 2 ignored measured full
  workspace at stack head before docs; fmt CI 35-crate
  list clean every branch, clippy `--workspace
  --all-targets -D warnings` clean. Backlog: JSONL
  wholeTurns window (owner confirmation), daemon
  post-claim abort / RPC abort counters, provider sleep
  deflake remaining clusters, registry scan cap (owner),
  owner list unchanged.
- Loop 74 (2026-12-26, 8 units + docs, stacked on main
  `550f32c` PR #905; loop 73 merged PR #897-#905, real
  4-provider gate PASS on its head): routed MCP normalize
  moves payload allocations (owned row projection, take
  fields) instead of payload+clone peak, retained-reply
  charge travels through tools/call wrap (wrap/envelope
  move, no json! tree clones), routed scalar fields coerce
  string/bool/number-or-null and every non-list arm caps
  at the list budget; configured plugins cap 256 with id
  validation at config load, provider overrides cap 256
  with 64-char id cap and HashSet listing dedupe; forge
  facts/poll field caps hoisted and applied across
  GitHub/GitLab/Gitea (poll rateLimit shape fixed, error
  capped); typo-key written length bounded against
  separator padding; jsonrpc abort/flood tests
  condition-wait on test-only stdin counters instead of
  fixed sleeps. Tests 2231 passed / 0 failed / 2 ignored
  measured full workspace at stack head before docs; fmt
  CI 35-crate list clean, clippy `--workspace
  --all-targets -D warnings` clean. Backlog: JSONL
  wholeTurns window (owner confirmation), daemon
  post-claim abort / RPC abort counters, provider sleep
  deflake remaining clusters, registry scan cap (owner),
  owner list unchanged.
- Loop 73 (2026-12-26, 8 units + docs, stacked on main
  `363d14b` PR #896; loop 72 merged PR #888-#896, real
  4-provider gate PASS on its head): registry disk scan
  drains records instead of clone layers (legacy candidates
  keep paths only, merge skips serializing live/moved ids);
  descendant-veto, archive cascade, rewind child retire,
  workspace-archive/stamped/recovery scans are projected
  tuples, no production clone-all registry listing remains;
  routed MCP lists enforce the local 64MiB ListByteBudget
  with projected-size pre-charge (sparse-row expansion
  refuses), routed logs/queue/single-object results get
  the local caps; `env::set_var` eliminated repo-wide
  (injected lookups, recorded env_remove assertions) and
  banned in CI; workspace merge compares structs instead
  of serializing Value trees per write. Tests 2226 passed /
  0 failed / 2 ignored measured full workspace at stack
  head before docs; fmt CI 35-crate list clean every
  branch, clippy `--workspace --all-targets -D warnings`
  clean. Backlog: JSONL wholeTurns window (owner
  confirmation), daemon post-claim abort / RPC abort
  counters, MCP routed move-not-clone retention charge,
  provider sleep deflake cluster, registry scan cap
  (owner), owner list unchanged.
- Loop 72 (2026-12-26, 7 units + docs, stacked on main
  `6833b91` PR #887; loop 71 merged PR #880-#887, real
  4-provider gate PASS on its head): principal.list
  settles through BoundedRows over a borrowed-credential
  visit; MCP tools/call wrap is pre-capped by exact
  counted length before duplicating the result;
  registry projected/any scans replace clone-all at
  startup/reload/visible/workspace-reference/schedule
  retention; schedule load enforces its cap before
  read+parse with one coalesced warning; small daemon
  RPC string fields cap borrowed before clone
  (workspace.script.run, host.add/update); log fields
  cap at 512B and unknown timeline rows warn once +
  summary with sanitized type; manifest permissions/icon
  caps; docs honesty (OMP target contract, testing,
  plugin timeouts, reload guidance, smoke pin).
  Tests 2222 passed / 0 failed / 2 ignored measured full
  workspace at stack head before docs; fmt CI 35-crate
  list and clippy `--workspace --all-targets -D warnings`
  clean. Backlog: JSONL wholeTurns window (gap+wholeTurns
  behavior needs owner confirmation), daemon post-claim
  abort / RPC abort counters, registry scan clone-drain,
  MCP routed list budget, registry scan cap (owner),
  owner list unchanged.
- Loop 71 (2026-12-26, 7 units + docs, stacked on main
  `e51116d` PR #879; loop 70 merged PR #871-#879, real
  4-provider gate PASS on its head): config path lists
  intern segments (`Arc<str>`) and join under a 1MiB budget
  with a truncation marker (deep-prefix amplification);
  MCP local `agent_logs` non-wholeTurns ceiling +
  `list_hosts` byte budget parity; daemon auth/unsubscribe
  fields cap borrowed before clone (permissions entry,
  label, externalSubject, credential/principal ids,
  agentId); forge GitHub checks cap 500 + field caps;
  MCP flock tests signal-release holders, no wall-clock
  bounds; plugin gated-epoch tests condition-wait spawn
  count; CI examples/smoke split out of the 45m test job.
  Tests 2219 passed / 0 failed / 2 ignored measured full
  workspace at stack head before docs; fmt CI 35-crate
  list and clippy `--workspace --all-targets -D warnings`
  clean. Backlog: JSONL wholeTurns window, daemon
  post-claim abort / RPC abort counters (core claim
  counter owner fork), registry clone-all projected scan,
  MCP tools/call wrap pre-cap, principal.list BoundedRows,
  registry scan cap (owner), owner list unchanged.
- Loop 70 (2026-12-25, 7 units + docs, stacked on main
  `581e6de` PR #870; loop 69 merged PR #863-#870, real
  4-provider gate PASS on its head): queue-track test
  seed settles the first turn before holding the queue
  (root cause of the `queue_track_rpc_permissions_and_roundtrip`
  CI flake loops 64/69); MCP local `list_agent_queue`
  size-invalidates oversize snapshots from the descriptor
  like the daemon instead of clone-all; workspace label
  catalog caps name/color/extra/count and label mutation
  responses settle through BoundedRows; residual unknown/
  has-no error echoes cap at 256 bytes; non-wholeTurns
  `agent.logs` pages over 64MiB refuse `resource_limit`
  (wholeTurns contract unchanged); AgentsError Display
  echoes cap at 2048/8192 bytes; provider grandchild-kill
  tests pidfile-wait + poll-pid-dead instead of fixed
  sleeps. Tests 2216 passed / 0 failed / 2 ignored measured
  full workspace at stack head before docs; fmt CI
  35-crate list and clippy `--workspace --all-targets
  -D warnings` clean. Backlog: JSONL wholeTurns window,
  plugin gated-epoch / daemon post-claim abort deflake,
  flock wall-clock discriminators, RPC abort sleep-cluster
  counters, registry scan cap (owner over-cap call), plus
  the unchanged owner/design/external list.
- Loop 69 (2026-12-25, 7 units + docs, stacked on main
  `897d2e8` PR #862; loop 68 merged PR #855-#862, real
  4-provider gate PASS on its head): the post-return
  event drain counts toward the cumulative turn total
  budget (`try_recv_counted`), so a provider that queues
  a flood and returns settles `turn_total_budget_exceeded`
  instead of clean — root cause of the
  `turn_total_budget_aborts_paced_flood` flake in loops
  63/64/68, with a burst regression test; daemon
  `plugin.list`, `workspace.labels.list` (with `colors`
  extra), `host.list` (with `selfServerId` extra), and
  `provider.list` settle through BoundedRows over visit
  APIs (`visit_infos`, `visit_workspace_labels`,
  chunked `visit_provider_catalogs` probing 24 at a
  time, later chunks never probed once the caller
  refuses), and MCP local `list_providers` joins the
  64MiB ListByteBudget; single JSONL timeline appends
  delegate to the chunk path (take-out + rollback
  checkpoint) instead of cloning the whole mirror
  projection per append; remaining hostile error echoes
  cap at 256 bytes (plugin/provider ids, MCP unknown
  tool, plugin unknown host method / initialize key,
  protocolVersion wrong-type names the type instead of
  echoing the value, MCP cursor field no longer echoed);
  daemon `agent.logs` moves page fields instead of
  cloning the page and charges its retained size to the
  shared budget while serializing. Tests 2204 passed /
  0 failed / 2 ignored measured full workspace at stack
  head before docs; fmt CI 35-crate list and clippy
  `--workspace --all-targets -D warnings` clean.
  Backlog: agent.logs page byte ceiling for
  non-wholeTurns + JSONL wholeTurns window, plugin
  gated-epoch / daemon post-claim abort deflake, flock
  wall-clock discriminators, AgentsError Display echo
  caps, RPC abort sleep-cluster counters, registry scan
  cap (owner over-cap call), plus the unchanged
  owner/design/external list.
- Loop 68 (2026-12-25, 7 units + docs, stacked on main
  `5a7b6c0` PR #854; loop 67 merged PR #847-#854, real
  4-provider gate PASS on its head): git-limiter tests run
  on isolated `Arc<GitLimiter>` instances with
  condition-waits and `recv_timeout`, rate window split
  into its own test, no global configure; workspace
  descriptor visits materialize in chunks of 32 with
  early stop and no fallback clone, and daemon
  `workspace.list` settles through BoundedRows with a
  dead-connection check; host `agent.list` and MCP local
  `list_agents`/`list_workspaces`/`schedule_list` carry a
  64MiB serialized byte budget over visit rows, refusing
  `resource_limit` instead of a partial listing; queue
  restore pages recipients by keyset batch of 1000
  (`list_recipients_batch` subquery), fail-closed on any
  batch error; daemon clone-before-cap checks
  serialized/retained caps on the borrowed subtree before
  cloning agent.create featureValues/providerOptions/
  mcpServers, schedule cadence/target (admission limit),
  and plugin arguments/settings/tunnel/provider/worktree,
  same downstream errors; workspace.create's detached
  commit keeps only the capped `worktree_request`, not a
  body clone, and agent.logs projects its cursor to
  seq/epoch/retirementCount; MCP enum/timezone errors no
  longer echo the supplied value, daemon agent/workspace
  id echoes cap at 256 borrowed bytes, and the CLI bounds
  hostile daemon reason/code/message echoes. Tests 2203
  passed / 0 failed / 2 ignored measured full workspace
  at stack head before docs (one earlier full run flaked
  `turn_total_budget_aborts_paced_flood` under parallel
  load; single-test rerun and full rerun clean). Real
  4-provider gate PASS on its head before shipping. Backlog: RPC abort sleep-cluster
  counters, registry scan cap (owner over-cap call), plus
  the unchanged owner/design/external list.
- Loop 67 (2026-12-25, 7 units + docs, merged PR
  #847-#854 to main `5a7b6c0`; loop 66 merged PR #839-#846, real
  4-provider gate PASS on its head): fork-journal startup
  reconciliation pages distinct scope ids in keyset batches
  (scope_id only) with a registry refresh per batch and a
  cursor that advances past failed clears; queue restore
  prechecks the light recipient summary (stored_bytes summed
  in SQL) and freezes a recipient past 10,000 rows or
  256MiB stored bytes before any payload loads, rows
  preserved and siblings restoring, boundary values normal;
  snapshot listings count children with the borrowed
  registry scan and clone one record per listed agent
  instead of clone-all twice; the schedule attachment walk
  is iterative over borrowed segments, materializing a
  middle-truncated path only on error; unknown-key error
  echoes are bounded everywhere (128-byte keys, 16 shown,
  then `and N more`: schedule fields, MCP tool arguments,
  skills selection, MCP server config, providerOptions);
  grandchild group-kill tests pidfile-wait before the kill
  and poll the pid dead (zombie counts) instead of sleeping
  past a marker, and the plugin usage-respawn test injects
  a 5ms backoff and condition-waits the spawn count. Tests
  2191 passed / 0 failed / 2 ignored measured full
  workspace at stack head before docs (one earlier full run
  flaked `git_limiter_rate_concurrency_and_lane_order` on
  shared global limits; rerun clean, single-test rerun
  clean). Real 4-provider gate NOT run for loop 67: no
  provider key was present in the implementing agent's
  context/environment, so no evidence is claimed and no
  waiver recorded — gate or explicit waiver required
  before shipping. Backlog: RPC abort sleep-cluster
  counters, registry scan cap (owner over-cap call), plus
  the unchanged owner/design/external list.
- Loop 66 (2026-12-25, 7 units + docs, merged PR
  #839-#846 to main `030877a`; loop 65 merged PR
  #831-#838, real 4-provider gate PASS on its head): external-state
  fingerprint streams a commutative combine instead of
  collect+sort per list; JSONL migration (stream + staged
  re-parse) charges the shared parse budget, moved to the
  `agents-js` leaf crate and re-exported from agents-core;
  SSH Include glob matching is memoized (no exponential
  `*a*a*...b`) with scanned-entry/arg/pattern caps
  fail-closed; config typo diagnostics length-precheck
  huge keys and cap reported pairs at 32; plugin-startup
  tests gate on markers with a daemon
  `plugin_initialize_timeout` override instead of
  7s/8s/10s wall-clock races; RPC test hang guards widen
  to 30s; remaining user-visible Paseo strings go
  agents-primary (contract expectations updated, no
  parser matched them) and plugin validate warnings cap.
  Tests 2185 passed / 0 failed / 2 ignored measured full
  workspace at stack head before docs. Backlog: RPC abort
  sleep-cluster counters, registry scan cap (owner
  over-cap call), queue-restore/fork-journal caps,
  grandchild-kill test deflake, plus the unchanged
  owner/design/external list.
- Loop 65 (2026-12-25, 7 units + docs, merged PR #831-#838
  to main `409e9fb`; loop 64 merged PR #821-#830, real
  4-provider gate PASS on its head via OpenRouter
  `recursive/flint-v1.1:free` before the remainder shipped):
  plugin declared sets are Arc-shared instead of deep-cloned
  per authorize call; MCP/plugin error echoes are capped
  (8 KiB MCP, unknown-key lists truncated, failed-plugin
  last_error bounded at seed); the skills managed-files
  manifest migrates to `.agents-managed-files.json` with
  legacy `.paseo-managed-files.json` read-fallback and
  removal on sync/retire; file-observer ignored roots are
  count/byte capped fail-closed; schedule load enforces
  MAX_SCHEDULES and its disk fingerprint streams a
  commutative combine instead of collect+sort; internal
  names go agents-primary (`agents-core.db` errors,
  `agents-skills-transaction` owner with legacy accepted);
  CORS origins capped at 256 with HashSet dedup and the
  bundled-skills list is capped. Backlog: RPC abort
  counters/hang-guard, JSONL migration parse charge,
  registry scan cap (owner over-cap call), plugin-startup
  deflake residual, external fingerprint streaming, plus
  the unchanged owner/design/external list.
- Loop 64 (2026-12-25, 9 units + this docs unit, stacked on
  main `8cb5ea0`): CI deflakes first — mirror-budget row
  timestamps are pinned so retained-byte totals stop depending
  on `Utc::now()` fractional-zero trimming, the CLI contract
  tests discover their daemon via `daemon-listen.json`, auth
  limiter counter asserts condition-wait instead of fixed
  sleeps, and the CLI flock worker tests release on a signal
  instead of an elapsed bound; then the auth store fails
  closed when its legacy fallback is unreadable instead of
  falling through, `set_mode`/`set_model` recheck
  session/provider and fail closed on catalog errors, plugin
  settings are charged before the pretty render and serialize
  errors propagate, the plugin hook queue is bounded by
  retained bytes and drops stale-epoch jobs, and the Claude
  task tool id is capped while a deferred OpenCode kill is
  latched. This docs unit drops the dead
  `docs/paseo-core-boundary.md` reference, makes config-patch
  tool-policy error paths echo the spelling used
  (`agentsTools` canonical, `paseoTools` legacy alias), fixes
  the PORTING.md crate arithmetic (8 runtime + 27 domain
  leaves + `agents-protocol` shim = 36, drift-tested), and
  refreshes these status files. The skills managed-files
  manifest keeps its `.paseo-managed-files.json` name: renaming
  it is a separate migration (existing installs must keep
  being read), recorded in the backlog below, not done here.
  Real 4-provider gate NOT proven for loop 64 and no waiver
  is claimed for this batch; the loop 58-61 waiver does not
  cover it. Backlog remaining: host-link deadline-exemption
  ceiling (owner number), finish-notification 'following'
  (owner fork), L5 helper deletion (waits on contract
  vectors), `.paseo-managed-files.json` rename migration,
  and the stretch items below; owner/design/external list
  otherwise unchanged.
- Loop 63 (2026-12-24, 10 units + docs, merged
  2026-12-24/25 to main `8cb5ea0`, PR #810-#820): ACP catalog retained
  bytes are aggregate-capped at parse (2 MiB) and catalog
  construction (4 MiB, thinking bundle whole-or-not-at-all,
  dropped entries flag incomplete) instead of multiplying
  per-field caps into ~800 MiB; the plugin response clone
  pays its retained-size estimate against the shared parse
  budget before cloning and the guard travels to every
  issuing surface's cap check; a turn queued at the turn
  gate rechecks generation/session/machine while queued
  and after the permit (stop abandons without settle,
  interrupt/eviction settles canceled, provider never
  spawns on a closed session); create/fork admission
  holds the workspace archive lane across the archived
  recheck and insert, so no active agent strands in an
  archived workspace; interrupt rechecks its captured
  session+machine target after the hold persist and the
  provider await, and fork rereads the source record
  under the op lock (and again after ensure) instead of
  building from a pre-lock snapshot; daemon
  list/subscription responses are built row-by-row,
  charging serialized bytes against the connection's
  remaining outbound capacity and retained bytes against
  the shared budget; host.call charges the params clone
  against both inbound budgets, moves (never clones) the
  payload tree into the forwarded frame, and reserves
  the transport budget before admission/eviction/
  serialization; MCP agent config inputs retained
  durably are capped at core admission and MCP
  validation (256 KiB serialized per field, 1 MiB
  retained backstop, 64-entry counts); permission and
  provider session/native ids are byte-capped at 8 KiB
  (`MAX_PROVIDER_ID_BYTES`, never truncation) across
  ACP/Codex/OpenCode/Claude/Pi/MSP and core
  defense-in-depth; dead legacy plugin boundary types
  (the only `paseo_frame`/`paseo_close` spelling) are
  deleted and the native-tools wire key serializes as
  `supportsNativeAgentsTools` with
  `supportsNativePaseoTools` read as alias. Tests 2165 passed / 0 failed /
  2 ignored measured full workspace
  (`cargo test --workspace --locked`) at stack head
  `398b8ff` before the loop-63 docs unit; fmt (CI 35-crate list)
  and clippy workspace `-D warnings` verified on every
  loop-63 branch with this unit. Real 4-provider gate
  NOT proven for loop 63 and no waiver was claimed for
  that batch; the loop 58-61 waiver does not cover it.
  Backlog unchanged: host-link deadline-exemption
  ceiling (owner number), finish-notification
  'following' (owner fork), L5 helper deletion;
  owner/design/external list otherwise unchanged.
- Loop 62 (2026-12-23, 8 units + status docs, merged
  2026-12-24 to main `78bf81f`, PR #801-#809): spawned-RPC body clones
  in the daemon charge retained size against the global
  and per-physical inbound budgets before cloning
  (`resource_limit` past either, handler does not run);
  the MCP stdio writer sheds large lines instead of
  waiting on its queue budget; plugin hook dispatch
  concurrency and retained hook results are bounded;
  plugin stop/restart recheck registration after the
  lifecycle queue; core joins stop observations in
  parallel under one aggregate deadline; the CLI daemon
  client bounds ignored frames cumulatively (10,000
  frames / 64MiB per call) and accepts null
  channel-envelope optionals; MCP envelope-probe skip is
  bounded and MSP ids/cursors are capped; plugin start
  holds the lifecycle lock across seeding and the latent
  unbounded store helpers (`load_items`,
  `list_all`/`load_queues`, `last_assistant_message`)
  are deprecated with bounded page/tail replacements
  named. Audit residual L4 is closed by the ignored-frame
  budget; L5 is narrowed, not closed — the helpers have
  no production caller and are deprecated, but deletion
  still waits on the contract vectors that exercise them
  as oracles. Tests 2141 passed / 0 failed /
  2 ignored measured full workspace
  (`cargo test --workspace --locked`) at stack head
  `a6b7485` before its docs unit. Real 4-provider gate
  NOT proven for loop 62:
  OpenRouter free models hit severe rate limits and no
  provider key was present in the coordinator env, so
  this stack ships on unit tests only until the real
  gate runs; the loop 58-61 waiver (below) does not
  cover it. Backlog: host-link deadline-exemption
  ceiling (owner number, below), finish-notification
  'following' (owner fork, below), L5 helper deletion;
  owner/design/external list otherwise unchanged.
- Loops 58-61 held stack (authored 2026-12-19, merged
  2026-12-23/24 to main `391cbe9`, PR #778-#800): the
  late loop-58 units (#778-#782), late loop-59 units
  (#783-#791), loop 60 (#792-#795), and loop 61 (#796,
  #797, #799, #800) were held by the mechanical ship
  gate, then shipped under the owner's waiver scoped to
  that held stack only. The waiver does not cover later
  batches. Real 4-provider gate is NOT proven for loops
  45-61; those loops must not be described as real-gate
  proven. OpenRouter free models were rate-limited
  (severe 429s, especially on tool calls) and no
  provider key was present in the coordinator env.
- Loop 61 (merged PR #796, #797, #799, #800): MCP
  `notifications/cancelled` covers pending and in-flight
  requests; host-link exempts the remaining forwardable
  long RPCs from the call deadline; plugin contribution
  results and usage-listing retention are capped;
  `plugin.stop` is gated behind the session authority
  epoch. The growing host-link deadline-exemption list
  needs an owner-set ceiling (which RPCs may be exempt,
  and how many) instead of accreting per loop.
- Loop 60 (merged PR #792-#795): MCP stdio writer queue
  is byte-bounded with a single-response cap; retained
  size is charged in MSP backfill and CLI daemon
  updates and daemon frames are parse-guarded;
  observation unsubscribe on archive/replace is bounded
  and publishes are gated on teardown; docs mark
  following, terminal, setup, and presence as target
  contract, not shipped behaviour. Finish-notification
  'following' remains an owner fork (caller scope,
  Claude idle-wakeup ingestion, delegated-pending
  definition, wire exposure, 24h/restart/epoch
  semantics) — do not invent it.
- Late loop 59 (merged PR #783-#791): redaction gaps
  (double-space auth, all cookie pairs, newline values,
  bare pass/seed); origin cache refuses credential
  query/fragment/scp passwords and never negative-caches
  transient git failures; pending observation drain
  re-reads the registry on the archive lane and JSONL
  first append fsyncs the parent dir; OpenCode
  announcement read is pinned across liveness ticks so
  split writes survive; retained size is charged per
  node in the timeline mirror, event ring, and turn
  channel; host-link exempts list reads and agent
  create/archive/delete from the 30s call deadline;
  plugin manifests deny fetch-shape/partial-clone git
  keys and proxy/agent/tool env; forge treats null
  optional RPC fields as absent and normalizes the
  pinned GitHub host; docs honesty corrections
  (provider-key, hub prompt, plugin ls, daemon-client
  claims).
- Late loop 58 (merged PR #778-#782): skills sync
  refuses a symlinked skill directory; plugin error
  redaction, metadata measure, and config patch size are
  bounded; refreshing list RPCs spawn, external refresh
  is single-flight, and the forge origin is cached; git
  limiter heads are per-lane with targeted wakeups and
  skills status hashes are cached; OpenCode serve spawns
  on `--port 0` and the announced endpoint is verified
  before auth.
- Loop 59 (2026-12-20/21, merged to main `a9e3d55`
  through PR #760-#774, 15 PRs + docs): fairness/bounds
  completion plus protocol timeline, folding in the
  unit-0 audit (4 HIGH / 12 MEDIUM / 7 LOW; all HIGH
  and MEDIUM closed, LOW L1/L2/L3/L6 closed, L7 assessed
  inherent, L4/L5 recorded as residuals below) — schedule mutations take per-id
  locks with a separate load gate, CLI config and skills
  import run off async workers and skills status serves
  a published snapshot under flock contention; the agent
  registry is sharded per id (reads serve committed
  clones, merge scans run detached under per-id version
  guards, external refresh never queues) and idempotent
  creates lock per (namespace, key) instead of one
  global creation lock; creation is capped (10,000
  agents, 1,024 schedules, schedule agents stamped and
  pruned to the newest 50 per schedule, admission
  atomic at the boundary); durable timeline history is
  budgeted per agent (256MiB active history dropping
  oldest whole-turn segments, retired payloads purged
  past the newest 8 retirements, retirement records and
  keys kept); completed idempotency receipts sweep after
  30 days at primary startup (admitted/dispatching and
  the `agent.fork` journal never swept, keys reusable
  after TTL) and connection fairness is per physical
  connection (16 long RPCs shared across channels, 8MiB
  outbound floor per physical, 128MiB parse cap per
  physical, 32 pre-auth connections per IP); provider
  turns run under a 64-wide core gate with per-turn
  budgets (65,536 events / 256MiB) and a 10-minute idle
  deadline exempting permission waits; `wholeTurns`
  pages keep the never-split contract under a 64MiB
  wire-estimated safety ceiling measured in SQL; forge
  JSON parses charge the shared parse budget and Gitea
  pages are size-checked, SQLite reads run on per-backend
  WAL read connections instead of one global mutex, auth
  reads serve a fingerprint-validated snapshot, MCP
  live-config refresh publishes off-lock, expired
  finish-poll slots sweep, retired provider clients
  prune on idle-collect/archive, queue recipient rows
  delete with their agent, the store reclaims its
  freelist incrementally, and inotify tombstones drop
  at zero; timing flakes de-flaked deterministically
  (condition waits and test seams replace fixed sleeps,
  mutation-proved against a false-pass in the
  password-set abort test); protocol timeline completed
  — steered and batch-joined prompts record canonical
  user rows under their client message ids
  (`canonicalSubmittedPrompts`), `agent.logs` serves
  projected subagent pages behind a capability gate with
  sidechain persistence (`projectedSubagentTimeline`),
  and file observation gained the git-dir canary plus
  the 30s-doubling setup-timeout ladder (1h cap);
  hardening — `everyMs` floor 1000ms at admission
  (persisted below-floor schedules still load and fire),
  `merge_provider_options` converged into the kernel,
  16 dead pubs removed, COMPAT `remove after` drift
  guarded by source-scan tests. Tests 2060 passed /
  0 failed / 2 ignored measured workspace head (loop 58
  baseline 1979); fmt and clippy clean on every loop-59
  branch. Real-agent E2E per unit through the daemon/MCP
  with OpenRouter free models via the Codex provider
  (10-key pool, rotated on free-tier 429); E2E found and
  fixed defects beyond the plan (wholeTurns ceiling
  measured durable bytes while wire pages ran ~2x,
  everyMs floor initially skipped legacy schedules at
  load, one `sqlite`-cfg break from the recipient
  cleanup). Owner-approved defaults shipped: receipt
  TTL 30d completed-only, fairness per physical
  connection, agent cap 10,000 + keep 50/schedule,
  history budget 256MiB/agent, wholeTurns ceiling
  64MiB/page. Numbers chosen in-loop and flagged for
  owner review (not owner-approved): child cap 128 +
  spawn depth 16, retired-payload retention 8, turn
  gate/budgets/idle deadline above, file-observation
  setup deadline 30s, everyMs floor 1000ms, COMPAT
  remove-after 2027-06-01. Open scope questions for the
  owner: cap the JSONL degraded fallback's wholeTurns
  page; prune retired clients on the `delete_agent_gated`
  path too; kernel-crate definition-only pubs (~44)
  outside the dead-pub drift scope; F1 residual —
  `workspace_agent_abort_queued` pre-claim phases still
  sleep 200/300ms and need a per-gate claim signal in
  core. Audit residuals still open: L4 (CLI daemon
  client's ignored-frame loop is deadline-only, no
  count/byte budget) and L5 (latent full-materialization
  helpers — `load_items`, `list_all`/`load_queues`,
  `last_assistant_message` — still uncapped; cap or
  delete before a production caller lands). Backlog
  remaining: stretch/owner/external list below.
- Loop 58 (2026-12-20, merged to main `8e15f15` through
  PR #749-#758, 9 units + docs): resource bounds and lock
  fairness — turn settle counts timeline rows in O(1)
  instead of deep-cloning the run result; streaming
  timeline appends batch per coalescer flush (256-row
  chunks, one SQLite commit per chunk, per-item fallback);
  projection mirrors share a 256MiB process-global budget
  (largest-first eviction, 1-row floor, enforced after
  appends/folds and rewind rebuilds); MCP
  finish-subscriptions file IO and host server-id
  resolution move off async workers (spawn_blocking,
  OnceCell cache, async list_hosts); host-link insert
  snapshots the registry off-lock and revalidates
  epoch/generation/fingerprint at publish instead of
  holding the links lock across the flock wait; host
  registry reads serve a stamp-certified lock-free fast
  path (corrupt still errors, missing still empty) and
  no-op identity pins skip the flock; workspace reads
  serve a published snapshot and secondary-core reload
  skips contended passes instead of queueing reads;
  JSONL migration backlog closed (streaming since
  `6541dbe`) with batch-flush atomicity, duplicate
  collapse, and 100MiB line-cap tests pinned, timeline
  seed creates stream through staged replace (seed rows
  canonicalize like migration, corrupt seed seqs fail
  closed), dead `prompt_rows` removed; smoke harness
  waits for daemon exit before removing its home. Tests
  1979 passed / 0 failed / 2 ignored measured workspace
  head (loop 57 baseline 1943); fmt and clippy clean on
  every loop-58 branch. Real-agent E2E per unit through
  the daemon/MCP with OpenRouter free models via the
  Codex provider (units 1-7b; unit 8's continuation turn
  used the mock provider after the free-tier daily quota
  exhausted); E2E found and fixed two defects beyond the
  plan (cold-link connects failing under registry flock
  contention, secondary reload queueing workspace reads).
  Backlog remaining: receipt retention TTL (owner);
  connection-fairness thresholds (owner); schedule
  per-id lock (loop-58 stretch, not taken); schedule/
  config sync-IO re-check; owner/design/external list
  otherwise unchanged.
- Loop 57 (2026-12-19, stacked on main `1d98909`, 9 units
  incl. docs): bcrypt verify cost capped, stored password
  hash and top-level extra fields bounded; `plugin.restart`
  gated on the session authority epoch; plugin host
  notifications commit against the issuing generation
  (stale generation sends nothing and consumes no
  dedupe/rate slot, tunnel open rechecks authority before
  promoting the reservation, wrong-typed notification
  fields refuse `-32602`); auth/forge bounds — bearer
  attempts fall through to password verify only on
  InvalidCredential (throttled/store/join errors record no
  password attempt), forge checkout cwd gated at dispatch
  and in each provider client, poll-budget merges only
  complete observations from the same-or-newer reset
  window; turn settle saves the record exactly once and
  surfaces save failures (publish only after the save, a
  failed save leaves the pre-settle record retryable);
  timeline fold linear (one reverse scan, in-place chunk
  append, amortized mirror compaction) and appends
  seq-only without cloning the stored item; event bus
  skips no-receiver retention and weak-lock sweeps are
  amortized; catalog probes parallel and bounded,
  missing-binary negative cache, lazy fan-out snapshots;
  docs honesty — timeouts, counts, queue and permission
  claims corrected. Tests 1943 passed / 0 failed /
  2 ignored measured workspace stack head (loop 56
  baseline 1903); fmt and clippy clean on every loop-57
  branch. Real 4-provider dogfood NOT claimed (provider
  key absent) — 0/4 with honest auth failures; the
  OpenCode unauthenticated missing-env hint was observed
  in real use. Backlog remaining: timeline batch append;
  projection global budget; run-result clone; receipt
  retention TTL (owner); connection-fairness thresholds
  (owner); owner/design/external list otherwise
  unchanged.
- Loop 56 (2026-12-19, merged to main `1d98909` through
  PR #730-#738, 8 units
  + docs): plugin reload gated on the session epoch with config
  re-read after resolve (entry unchanged and still enabled, or
  the reload refuses), resolve caps (2/session, 8 daemon-wide)
  held until the git child exits, and disconnect/authority loss
  cancelling the git resolve; forwarded and plugin-contribution
  calls (`host.call`, plugin
  tool/usage/tunnel/provider/worktree) epoch-gated before
  serialize and again before queue/write (refusal sends nothing,
  closes no shared channel), aborted password verifies still
  record the failure, redaction covers pass/pin/seed/mnemonic
  keys and webhook URLs; retained solicited host-link replies
  charge per-link (256 MiB) and process-global (512 MiB) budgets
  until the consumer drops them, an over-budget reply fails that
  call alone typed `resource_limit` outcome-unknown with the
  link up; provider process-death errors carry bounded redacted
  stderr tails (Codex/ACP/MSP/Pi/OpenCode/Claude),
  unknown/missing terminal reasons fail naming the bounded value
  (ACP stopReason, Codex turn.status, Pi length/aborted), and an
  OpenCode no-progress `<none>` detail names missing env vars as
  the likely Unauthorized cause; provider honesty — stub
  `start_turn` refuses `start_turn_unsupported`, missing
  binaries re-resolve on availability/create/resume so a later
  install needs no restart, catalog config (blank/duplicate
  model or thinkingOption ids, multiple defaults) diagnoses
  instead of publishing, resume handles and blank models
  validated; MCP announces live catalog changes
  (`notifications/tools/list_changed`, 2 s fingerprint poll plus
  announce-ahead-of-response, exactly once, never before
  initialize), `inspect_agent` and `list_providers` read-only
  tools, `workspace_status` workspaceId subject, scope/omissions
  documented; CLI status reports daemon presence (home-lock +
  trusted discovery), `daemon stop` identity-verified against
  the home lock, workspace pin/labels route to the daemon
  holding home, static `completion` for five shells, ls/list and
  delete/remove aliases, help Examples blocks; CI triggers on
  docs/** (drift tests read docs),
  glossary/docker/schedule/OpenCode honesty, random-exclusive
  embedded-example home, daemon-client create/prompt. Tests 1903
  passed / 0 failed / 2 ignored measured workspace stack head
  (loop 55 baseline 1869); fmt --check CI package list and
  clippy clean on every loop-56 branch. Real 4-provider dogfood
  NOT claimed (provider key absent) — OpenCode unauthenticated
  settle retested bounded at ~101-102s with exit 1 (boundedness
  PASS) but the detail is still `<none>` with no 401 cause
  named; unit 4 adds the missing-env hint for that case and
  parent re-runs the real gate before shipping. Backlog
  remaining: receipt retention TTL (owner); connection-fairness
  thresholds (owner); owner/design/external list otherwise
  unchanged.
- Loop 55 (2026-12-19, merged to main `f3ecac0` through
  PR #717-#729, 12 units + docs): OpenCode unauthenticated-retry hang — serve
  busy/retry, the user echo, and the empty assistant
  placeholder no longer count as progress, so the 90s
  first-progress abort fires instead of hanging past 180s
  on the timeout-less POST /message (a retry/error report
  after real progress starts the same bounded stall watch;
  part-cap truncation marker, incremental part accounting,
  linear SSE scan); auth commit order — claim the commit
  gate before the authority recheck, pairing issuer
  grants+binding+epoch snapshotted atomically,
  notifyOnFinish and plugin-settings persists gated on the
  session epoch; provider one-shot drain bounded after
  leader exit (30s/128MiB), prompt-writer EPIPE surfaced,
  Pi graceful shutdown group-kills grandchildren,
  malformed-line threshold (100 consecutive) for
  JSON-RPC/Pi/Claude, Claude permission_denials and
  cached-usage caps; CLI parity — workspace-create RPC/MCP
  aliases (`localCheckout`, `checkout-branch`), `host ls
  --json` selfServerId, skills commands/docs; timeline
  rewind and fork commits gated on the session epoch
  (journal rollback, queue hold reopened on refusal);
  eviction on virtual-channel exit and at physical
  disconnect before the writer flush, agent.stop holds and
  persists the queue before interrupting; plugin bounds —
  output floods share the host-callback token bucket,
  tool/session payload caps, hook dispatch refused past
  shutdown; daemon/host-link bounds — probe recheck,
  keepalive coalescing, binary-frame window budget,
  fan-out `agent.invalidated` on snapshot/removal races,
  signal handlers installed before bind; MCP
  respond_to_permission routed by serverId; CLI logs
  agent.logs parity — whole-turns, cursor
  epoch/retirement, full wire envelope local and routed;
  workspace.script.run RPC (workspace.write only,
  feature-flagged, host-link forwardable) with CLI
  run-script and MCP run_script serverId routing; examples
  subscribe streaming (daemon-client.py --subscribe,
  embedded subscribe_agent) and a total stdin frame-write
  deadline bounding slow-drip lock hold. Tests 1869
  passed / 0 failed / 2 ignored measured workspace stack
  head (loop 54 baseline 1822); fmt and clippy clean on
  every loop-55 branch. Real 4-provider dogfood NOT
  claimed (provider key absent) — the OpenCode unauth hang
  above was found in real use and treated in unit 1;
  parent retests it with the real gate before shipping.
  Backlog remaining: receipt retention TTL (owner);
  owner/design/external list otherwise unchanged.
- Loop 54 (2026-12-18, merged to main `6065a89` through
  PR #706-#716, 10 units + docs): commit gate (session
  authority epoch) extended
  to the remaining flock-bound mutations — schedule
  create/update/pause/resume/delete, skills
  save-selection/reconcile/uninstall/import-legacy, host
  add/update/remove + daemon config patch (claim inside
  the flock), credential/principal revoke, agent
  archive/delete/metadata/detach/attention-acknowledge/
  mode/model, workspace labels/title/pin/metadata, and
  workspace create/archive/restore + agent create as
  detached gated units (epoch rechecked at each commit
  point, rollback between points); abort/eviction before
  the claim commits nothing (`permission_denied`), abort
  after it completes eviction/teardown/persist/reload
  detached, unguarded wrappers keep CLI/MCP/local trust.
  Auth eviction serialized against the revalidation tick,
  daemon tests de-flaked; provider abort/close/interrupt
  settle canceled with the session dead (CLI/MSP/OpenCode/
  Pi); plugin provider-session/worktree long-call
  deadlines and shutdown/stop abort group-kill, host-link
  long forwards, hello-write/reap bounds and
  reconnect-policy clamp; MCP `agent_logs`, enriched
  list rows, `promote_queued_message` marked destructive;
  CLI daemon config get/update, agent
  mode/model/metadata/detach/attention and workspace
  title/metadata parity. Docs: settled turn-error codes
  (`turn_failed`/`permission_blocked`/`turn_aborted`/
  `turn_event_budget_exceeded`) listed in cli.md and
  rpc-index.md with drift-test literals, docs CI paths
  deduped and synced to pull_request. Tests 1822 passed / 0 failed /
  2 ignored measured workspace stack head (loop 53 baseline
  1793). Real 4-provider dogfood NOT claimed in
  coordinator env (key absent) — parent re-runs the real
  gate before shipping. Backlog remaining: receipt
  retention TTL (owner); remaining new-angle audit
  leftovers; owner/design/external list otherwise
  unchanged.
- Loop 53 (2026-12-18, merged to main `1e3b9a8` through
  PR #693-#705, 12 units
  + docs): detached/gated commit audit — schedule claim +
  fire-spawn as one detached unit (generation rechecked
  inside the flock), password/pairing commits gated inside
  the store flock (abort queued on the flock commits
  nothing, abort after claim still evicts), host registry
  commit + link invalidate and agent.create + initial-turn
  registration as detached gated units, abort-safe
  invalidate; provider abort guards — one-shot child
  spawn-guard + MCP temp-file guard, permission
  respond/set_mode requeue guards (generation-token
  restore, no successor overwrite), receiver-take guard
  marks aborted sessions dead; daemon virtual-channel and
  host-link publish rechecks, plugin spawn publish guard +
  tunnel abort safety; typed native-worktree branch errors
  (unknown_branch / branch_already_checked_out wire + CLI
  exit taxonomy); admission guidance wired into the core
  receipt and relayed daemon `agent.prompt`, MCP
  `send_agent_message` local/routed, CLI daemon-detach,
  host-link verbatim; MCP parity — `create_workspace`
  `checkout-branch` enum + refName conditional, schedule
  attachment refusal `attachments_unsupported:` prefix
  local/routed, permission `updatedInput`/`interrupt`
  documented daemon-RPC-only, switch payload doc gains
  finalText/error/code/canceled; strict RPC aliases —
  prompt/message exactly-one on `agent.prompt` and switch,
  switch `activeTurnBehavior: null` = absent, forge
  `state` refused (no consumer), plugin workspace-create
  conflicting top-level/nested fields and blank slug/ref
  refused. Tests 1793 passed / 0 failed / 2 ignored measured
  workspace stack head (loop 52 baseline 1763); fmt
  --check CI package list clean on every loop-53 branch. Real 4-provider dogfood NOT claimed
  in coordinator env — parent re-runs real gate before
  shipping. Receipt retention TTL (owner) remains
  backlog; the generic commit-after-evict treatment for
  the remaining flock-bound mutations landed in loop 54.
- Loop 52 (2026-12-18, merged to main `c0f9fb8` through PR #692, 12 units
  + docs): size estimators charge deep subtrees past the
  former depth cut and empty containers in stored extras;
  legacy config password cleanup is best-effort after the
  password commit lands (eviction/epoch refresh always run);
  undeliverable permission-response fields (selectedActionId,
  deny message) refuse per driver before the pending request
  is consumed; live set_mode refuses a selection a
  mode-overriding providerOptions value would undo, naming
  the mismatching keys, offline checks included; ACP learns
  mcpCapabilities (http/sse transports gated on the
  advertisement), protocolVersion must be exactly integer 1,
  dynamic modes follow the advertised mode select; catalog
  completeness: additionalModels-only stays incomplete,
  defaultModeId only from a reported current value, mock
  catalog/flags and supportsMcpServers typing honest; plugin
  initialize declarations strict (unknown keys, hook and
  capability names, capability/collection match) and tool
  inputSchema enforced host-side; core teardown resumable
  after an aborted start/stop instead of an ok no-op; daemon
  plugin startup concurrent while accepting, RAII serve
  cleanup on abort/shutdown; flock-bound RPCs spawn under
  the long-RPC cap, password hashing capped at 2 concurrent,
  external-state fingerprint mixes stat fields so same-len
  mtime-restored edits are seen; MCP slug-less worktree
  create records the existing worktree, explicit null means
  absent for optionals, notification envelope exact; CLI
  plugin/doctor/logs/forge/status parity and typed daemon
  startup exits (policy/config 2, OS bind/IO 1). Tests 1763
  passed / 0 failed / 2 ignored measured workspace stack
  head (loop 51 baseline 1727); fmt --check CI package list
  clean on every loop-52 branch. Real 4-provider dogfood
  NOT claimed in coordinator env (key absent) — parent
  re-runs real gate before shipping. Receipt retention
  TTL (owner) remains backlog; schedule claim / pairing
  redeem detached-commit audit done in loop 53.
- Loop 51 (2026-12-18, merged to main `d506088` through PR #679, 12 units
  + docs): provider honesty audit — providerOptions rejected
  key-specifically on drivers that consume none
  (supportsProviderOptions, Claude/Codex/OpenCode serve
  only); modeId validated against each driver spec at
  create/resume/set_mode, ACP pre-spawn catalog modes
  unknown (modes: [], incomplete) instead of a synthetic
  default; ACP model/mode config options verified against
  advertisement and the agent's reported current value,
  set_model(None) clear semantics defined per driver
  (unknown/unsendable default refuses, stamp untouched);
  unresolvable/malformed OpenCode models fail explicitly,
  Pi bare-model rule unified (create/resume accept, live
  switch to a different bare id refuses with guidance);
  stored MCP/MSP/provider-override config with no consumer
  fails instead of reporting applied. New audit: schedule
  target/config keys strict, nested attachments refused
  with path; plugin initialize/shutdown_all abort guards
  (cancel group-kills, settles failed, no wedged manager);
  provider close wins respawn races, spawn-readiness abort
  group-kills; finish-resume cap with durable FIFO excess,
  RAII host-link budget, detached config reload behind a
  commit gate; file watcher setup streams under the watch
  cap, stale attempts cannot install; CLI host add/remove
  route via daemon (link invalidation), labels/schedules
  refresh on list; CLI plugin/schedule/forge parity
  (plugins_disabled shapes, real schedule status, empty
  update refused, forge poll target cap) and
  --notify-on-finish/--no-notify-on-finish flags. Tests
  1727 passed / 0 failed / 2 ignored measured workspace
  stack head (loop 50 baseline 1678); fmt --check CI
  package list clean on every loop-51 branch. Real
  4-provider dogfood NOT claimed in coordinator env (key
  absent; auth fail-closed and error paths pass) — parent
  re-runs real gate before shipping. Owner/design/external
  list unchanged; receipt retention TTL (owner) remains
  backlog.
- Loop 50 (2026-12-18, merged to main `b28cd1e` through PR #666, 11 units
  + docs): loop-49 backlog done — queue entry descriptors
  cache serialized bytes/text digest/store fingerprint at
  admit (Arc text, persist fingerprint O(rows), unchanged
  persist skips before snapshot), descriptor-first queue
  snapshots (unchanged/oversize without clone, recipient
  check before fan-out build, serialize once), per-agent
  persist locks/gates, restore streams per recipient with
  per-agent freeze and clean-group re-sync skip. New
  audit: queue mutations abort-safe (phase-aware guards
  before first await, fingerprint/claim recorded inside
  the blocking closure, sync gate held by detached sync);
  systemPrompt delivered on Claude/OpenCode and rejected
  explicitly elsewhere (supportsSystemPrompt), thinking-
  OptionId delivered Claude/Codex/ACP/Pi and rejected
  elsewhere (supportsThinkingOption, catalog-validated);
  honest isUnattended (known unattended true, unknown
  absent), switch/schedule mode admission validated;
  MCP alwaysLoad delivered on Claude, undeliverable MCP
  fields rejected key-specifically per format; pairing
  invitations bound to issuing authority (password epoch/
  local credential/auth-disabled/credential id, revoke
  expires), CLI/legacy grandfathered; redaction covers
  named *Key kinds and one-time codes, echo/send bounds,
  host.call params strict, workspace.create validates
  before side effects, plugin tunnel target allowlist;
  docs/examples routing and reload-prerequisite drift
  fixed. Tests 1678 passed / 0 failed / 2 ignored
  measured workspace stack head (loop 49 baseline 1625);
  fmt --check CI package list clean on every loop-50
  branch. Real 4-provider dogfood NOT claimed in
  coordinator env (key absent; auth fail-closed and
  error paths pass) — parent re-runs real gate before
  shipping. Owner/design/external list unchanged;
  receipt retention TTL (owner) remains backlog.
- Loop 49 (2026-12-18, merged to main `d55a84f` through PR #654, 12 units
  + docs): loop-48 backlog done — queue replace diff-syncs
  in one transaction (retained rows keep seq/enqueued_at
  and unowned columns, unchanged rows unwritten, light-
  column compare heals corrupt columns) and queue
  fingerprints are SHA-256 hex over every core-owned
  field, not embedded prompt text. New audit: dispatch-
  batch receipts transition all-or-none in one
  transaction, running-agent steer fails closed when
  its receipt transition is refused; provider.list wire
  carries additive capabilities (capability matrix
  drift-tested, ACP learned flags cached, catalog-only
  specs claim nothing), synthetic pi-default/<id>-default
  models normalize to no override and static Codex/
  Claude catalogs report incomplete; idle sessions evict
  when their provider config fingerprint changes on
  registry replace, password sessions evict on external
  password rotation/clear (epoch digest, never the raw
  epoch); scp-like forge remotes strip credentials and
  virtual channels refuse a host.call/host.probe second
  hop; service-principal revoke guards fail closed on
  auth-store lookup errors; native archive hook wired
  best-effort after durable archive, doctor binaries
  resolve from provider specs (ACP spec wins); visible
  CLI flag help filled and provider/docs claims
  corrected; RPC permission gates and CLI routing
  classes drift-tested against docs. Tests 1625
  passed / 0 failed / 2 ignored measured workspace
  stack head (loop 48 baseline 1598); fmt --check CI
  package list clean on every loop-49 branch. Real
  4-provider dogfood NOT claimed in coordinator env
  (key absent; mock/smoke/error paths pass) — parent
  re-runs real gate before shipping. Owner/design/
  external list unchanged; queue fingerprint CPU
  cache/light descriptors and receipt retention TTL
  (owner) remain backlog.
- Loop 48 (2026-12-18, merged to main `2ae88b8` through PR #641, 12 units
  + docs): loop-47 backlog done — rewind resolves cuts
  with targeted indexed queries (no full timeline loads;
  JSONL streaming scan), fork copies in cursor-paged
  256-row chunks (one transaction/chunk), fetch text
  batching + light retire. New audit: evicted session
  close is terminal (no re-admit off-registry) + writer
  stall bound; host-link connect RAII guard (abort
  mid-registration closes link/transport); password-
  configured/epoch facts cached behind stat fingerprints
  (no store lock/parse per admit/server-info); plugin
  tunnel reservation released on abort, usage listing
  8-concurrent/60s total deadline, OpenCode password
  from OS RNG (no pid+time fallback); routed MCP
  notifyOnFinish persists via daemon agent.prompt,
  blank schedule strings refused at admission on all
  surfaces; unknown provider-override config keys are
  stored-no-consumer, never reported applied; explicit
  --daemon-url validated invalid_config/exit 2 on every
  command, plugin timeout maps to timeout/124 with
  routed deadline above respawn worst case; MCP schema
  conditionals mirror the validator, routed schedule
  timezone retime parity, docs drift corrected; queue
  persist skips unchanged, timelineCount exact from
  head, one-pass children map, hash projection
  identities, forge-web credential remotes stripped.
  Tests 1598 passed / 0 failed / 2 ignored measured
  workspace stack head (loop 47 baseline 1543); fmt
  --check CI package list clean on every loop-48
  branch. Real 4-provider dogfood NOT claimed in
  coordinator env (key absent; mock/smoke/error paths
  pass) — parent re-runs real gate before shipping.
  Owner/design/external list unchanged; queue
  diff-sync persist and receipt retention TTL remain
  backlog.
- Loop 47 (2026-12-18, merged to main `409cfb1` through PR #628, 10 units
  + docs): loop-46 backlog done — forge cancellation token
  into BoundedCommand (evict/abort kills local CLI group;
  forge-side request may still land), MCP + provider stdio
  parse-expansion charge on shared budget (JSON-RPC/Pi/
  Claude/one-shot/OpenCode, guard travels with item).
  New audit: agent.create+prompt and MCP create_agent
  detached turns under long-RPC/in-flight caps; finish
  notice generation/parent guards, no ghost queue; hello
  limiter wait bounded by hello deadline; fanout
  background cache, external-removal residue prune;
  startup exit parity + local auth machine codes;
  provider stdin WriteGuard poison-on-abort, Claude
  reader-death kill/respawn; startup queue restore O(n)
  + batched receipts, schedule fingerprint skip; fork
  journal reconcile orphans at primary startup. Tests
  1543 passed / 0 failed / 2 ignored measured workspace
  stack head (loop 46 baseline 1487); fmt --check CI
  package list clean on every loop-47 branch. Real
  4-provider dogfood NOT claimed in coordinator env
  (key absent; mock/smoke/error paths pass) — parent
  re-runs real gate before shipping. Owner/design/
  external list unchanged; rewind load-all perf and
  receipt retention TTL remain backlog.
- Loop 46 (2026-12-17, stacked on main `fa5c2ce`, 11 units
  + docs): loop-45 backlog done — JSONL migration streams
  through TEMP staging (later-duplicate-wins, validate
  before replace, O(one row) RAM), home subdirs private
  0700/symlink-refusing via agents-fs ensure_private_dir,
  generic private parents, rewind journal writes off the
  async worker. New audit units: forge permits held in
  the blocking closure + auth authority rechecked under
  the store flock; plugin write/callback generation
  guards; credential revalidation at admission; ssh -G
  gated on Match-exec config scan; broken builtin
  provider config unregisters the builtin + runnable
  flag; MCP live config reload of registry/tool policy;
  detach unknown/archived refused, blank model/thinking
  rejected in core; routed timeout exit 124, catalog/
  skills/MCP exit parity, Pi/OpenCode error honesty;
  JSON parse-expansion charge on a shared 512 MiB
  budget (daemon/host-link/plugin). Tests 1487 passed /
  0 failed / 2 ignored measured workspace stack head
  (loop 45 baseline 1447); fmt --check CI package list
  clean on every loop-46 branch. Real 4-provider dogfood
  NOT claimed in coordinator env (key absent; mock/smoke/
  error paths pass) — parent re-runs the real gate
  before shipping. Owner/design/external list unchanged;
  forge cancellation token, MCP/provider stdio parse
  charge, receipt retention TTL remain audit backlog.
- Loop 45 (2026-12-17, stacked on main `dd7b054`, 11 units
  + docs): loop-44 sync-IO backlog done — config/host,
  schedule, workspace-registry, and agent-registry file IO
  (flock waits, fsync writes, full rescans) run on the
  blocking pool under the existing serialization guards,
  schedule create no longer holds the map lock across the
  flock, startup store open/JSONL migration and async
  snapshot reads are off the executor; JSONL migration
  copies eliminated (consume-by-value, into_rows; true
  streaming staging remains backlog). New audit units:
  undo cancels every queued workspace archive (no
  worktree removal after undo); unanswered pending
  permissions cleared at turn settle with deny
  PermissionResolved (idle veto/leak fixed);
  catalogRefreshTimeoutMs clamped/rejected over 1h (no
  deadline-overflow panic); core-home 0700 race/symlink
  tightening + creation paths routed through ensure,
  skills copy temps 0600; FIFO state files refused
  (regular-file opens) and JSONL append per-agent locked
  on the blocking pool, not the global projections lock;
  startup recovery capped at 4 concurrent, delete_agent
  clears its receipts/intent/map residue; routed daemon
  error codes preserved with local exit parity, local
  plugin/forge codes match routed, MCP routed
  create_agent forwards notifyOnFinish. Tests 1447
  passed / 0 failed / 2 ignored measured workspace stack
  head (loop 44 baseline 1415). Real 4-provider dogfood
  NOT claimed in coordinator env (key/binaries absent;
  mock/smoke/error paths PASS) — parent re-runs the real
  Claude/Codex/OpenCode/Pi gate (model `xxx`, outside
  `.dogfood`) before shipping. Owner/design/external list
  unchanged; streaming JSONL migration staging, receipt
  retention TTL, home subdir modes, and rewind-intent
  journal write placement remain audit backlog.
- Loop 44 (2026-12-17, stacked on main `1513fed`, 14 units
  + docs): loop-43 leftovers done — every SQLite operation
  runs on the blocking pool under the existing global
  serialization guard (async workers never pin on sync
  SQLite; idle-test finish-notification race synchronized
  by opting the fixture children out of notify-on-finish);
  JSONL-fallback `agent.logs`/fetch/handoff load a bounded
  window (tail/after/before) streamed off the async worker
  with true min/max bounds for gap/hasOlder/hasNewer,
  wholeTurns alone loads all by documented contract, and
  fallback tail semantics fixed (was first page). New
  audit units: physical-session eviction evicts virtual
  channels and unregisters them (no orphaned authority /
  registry growth); MSP backfill retained pending+collected
  bytes bounded at 64 MiB, not just counts; capped
  serialized-length measure (no clone-to-measure in
  timeline limiter/mirror, OpenCode charge, CLI updates);
  file-observer tree walk iterative; plugin settings IO on
  the blocking pool; auth revalidation off the executor +
  forge poll budget not held across the `gh` subprocess;
  plugin crash reader reaps the child (no zombie until
  list/restart); stale MCP config temp files of dead pids
  swept once per process; `agent.fork` returns the wire
  projection, not the raw record (systemPrompt/nativeHandle
  leak + routed/local shape parity); host-link envelope
  identity validated locally with digest channel ids past
  the destination cap (no uncorrelated-reject hang);
  free-text redaction covers JSON/colon secret assignments;
  plugin error messages bounded + redacted with
  host-callback error codes preserved; docs truth pass
  (plugin reload wording, providers registry, example
  READMEs). Tests 1415 passed / 0 failed / 2 ignored
  measured workspace stack head (loop 43 baseline 1412).
  Real 4-provider dogfood PASS
  4/4 outside `.dogfood` (model `xxx`, sibling slice on
  main `1513fed`; parent re-runs the gate on the stack
  head before shipping). Owner/design/external list
  unchanged; registry/workspace/schedule/config sync-IO
  under locks and streaming JSONL migration remain
  audit backlog for later loops.
- Loop 43 (2026-12-17, stacked on main `4cf5a43`, 11 units
  + docs): mutating inline RPCs abort-registered (evict/
  attenuate mid-await cannot commit) + auth commit-point
  authority recheck; pairing invitations bound to issuer
  principal (redeem rechecks issuer live + grants, revoke
  expires its live invitations, CLI/legacy grandfathered);
  plugin host-callback bucket charged in reader + 32-task
  cap with bounded rate_limited replies, stdin lock split
  from `inner` (generation-tagged, bounded lock wait,
  shutdown never queues behind a wedged write); schedule
  run permit acquired before claim/record (unpermitted
  stays due, no interrupted/maxRuns burn); finish-
  subscriptions count cap 1024 (coalesce passes), resume
  scan throttled, observer RAII started-mark, unaccepted-
  terminal + dispatch-retry caps; provider doctor
  broken-config before mock/muse shortcuts, ls/catalog
  catalog-only + no false binary claim, routed detach
  `pid: null`; plugin `-32602` invalid-params parity
  local/routed + non-object tool arguments refused;
  permission response cross-behavior fields refused
  (core strict parse, CLI `--message` deny-only, MCP
  validator + schema); MCP `schedule_update` cadence
  exclusivity validator/schema, daemon `agent.create`
  `featureValues` fold, virtual-channel sessionPermissions
  caps; provider-template mode/cwd validation, docs drift;
  retired-client pruning per client instance (session ->
  client tracking) + bounded idle/close. Tests 1412 passed
  / 0 failed / 2 ignored measured workspace stack head
  (loop 42 baseline 1403); fmt --check clean on the CI
  package list on every loop-43 branch (agents-protocol
  excluded); clippy touched crates clean after the
  is_multiple_of fix. Real 4-provider dogfood attempted
  outside `.dogfood` (model `xxx`) but NOT claimed:
  provider key absent from coordinator env and claude/
  opencode/pi binaries absent (codex present, auth error
  honest); mock run, `scripts/smoke.sh`, plugin
  validate/ls/call, MCP tools/list + error paths, and CLI
  failure-path exit codes PASS real. Parent must run the
  real Claude/Codex/OpenCode/Pi file-edit gate with the
  key before shipping.

- Loop 42 (2026-12-17, stacked on main `2cd446f`, 10 units
  + docs): finish-subscription polls include
  background/archived, consumed watch re-registers on
  acceptance, pending readings capped; admission generation
  threaded into queue drain/steer, uuid queue ids;
  plugin host callbacks off the reader task, shutdown skips
  poisoned stdin; host-link charges every unsolicited frame
  kind, call rechecks pending after budget reserve,
  disconnect epoch blocks in-flight connect insert; daemon
  shutdown evicts sessions (detached long RPCs abort);
  parent-cycle guards (archive/rewind), schedule runs
  bounded to 4 concurrent; store scope counters/JSON fail
  closed, JSONL migration line cap; provider doctor
  catalog-only/disabled/not-registered/custom-mock;
  permission updatedInput/interrupt fail closed, docs drift,
  plugin-example non-object frame guards. Tests 1403 passed
  / 0 failed / 2 ignored measured workspace stack head
  (loop 41 baseline 1402). Real 4-provider dogfood NOT
  claimed: provider key absent from coordinator env; parent
  must run Claude/Codex/OpenCode/Pi file-edit gate (model
  `xxx`, outside `.dogfood`) before shipping.

- Loop 41 (2026-12-17, stacked on main `4559508`, 12 units
  + docs): queue corrupt rows fail closed; schedule outcome
  error bounded, loaded history normalized to newest 50,
  memory follows disk on persist failure; provider tracking
  bounds (OpenCode parts/messages, ACP catalog/permission
  options, permission fields) + aggregate stale-reject
  deadline; password rotation epoch CAS (stale proof cannot
  admit or overwrite, `password_changed`); inbound flood
  bounds (daemon binary frames, host-link pre-hello +
  unsolicited window, plugin log/malformed bucket + envelope
  caps); `inspect --json` wire projection (no
  nativeHandle/systemPrompt), `workspaceId` must exist at
  create; CLI `host add --kind ssh`, `permission respond`,
  `daemon password set|clear`; MCP envelope `-32600`, exit
  taxonomy, workspace kind default parity; FIFO-safe
  regular-file reads, flock/auth/fingerprint off async
  workers; workspace archive provenance stamped before
  cascade, JSONL mirror rolls back on write failure;
  plugin-examples routing/settings truth + KNOWN_SETTINGS
  drift test; clippy workspace `--all-targets` clean.
  Tests 1402 passed / 0 failed / 2 ignored measured
  workspace stack head (loop 40 baseline 1391); fmt
  --check clean on the CI package list on every loop-41
  branch (agents-protocol excluded). Real 4-provider
  dogfood attempted outside `.dogfood` (model `xxx`) but
  NOT claimed: provider key absent from coordinator env
  (Claude not logged in, Codex/OpenCode missing
  `PROVIDER_API_KEY`, Pi no API key; all exit 1 with honest
  errors). Parent must run the real Claude/Codex/OpenCode/
  Pi file-edit gate with the key before shipping. New CLI/
  MCP surfaces real-checked with the built binary (ssh host
  add/ls, password set/clear, permission respond no-daemon
  exit 1, unknown workspaceId exit 3, plugin validate
  missing exit 3, inspect JSON shape, MCP `-32600`).
  Owner/design/external list unchanged.
- Loop 40 (2026-12-17, merged to main `4559508` through PR #543, 10 units
  + dogfood unit + docs): provider one-shot stdout errors
  fail the turn, ACP/Codex/MSP setup RPCs bounded (30s,
  kill on timeout), Claude task/OpenCode children maps
  capped+pruned, OpenCode first-progress abort (90s) +
  bounded abort/kill-reap; dogfood: custom first model is
  default for Pi/OpenCode, OpenCode session errors surface
  the upstream excerpt, envPassThrough warnings only where
  relevant (doctor/daemon startup); daemon auth: password
  removal evicts password sessions, evict clears identity,
  auth store per-field caps, revalidation skip + log
  rate-limit, per-source-IP attempt limiter; plugin log
  redaction, git config denylist http cert/redirect keys,
  backslash/tab/CR/LF URL delimiter rejection; SSH
  transport process-group kill + finish_connect cleanup,
  daemon global inbound byte budget (256 MiB, hello
  exempt); stop/shutdown per-task deadlines, sqlite pragma
  verification (WAL/synchronous, in-memory exempt),
  embedder serve credential failure propagates, JSONL
  torn-tail cap, rename_durable parent-sync sites; CLI
  relative --cwd absolutized (create/run/schedule),
  schedule timezone unknown id exit 3, MCP keyed native
  worktree parentWorkspaceId hashed+set, RPC agent.create
  strict notifyOnFinish; workspace ls --all + MCP
  includeArchived, workspace create --background/
  --project-id, logs --after-seq/--before-seq paging;
  doc-link anchor validation + docs workflow paths,
  daemon-client home rules (tilde rejected, no strip),
  report-document exceptions documented, plugin-examples
  README snippet drift test. Tests 1391 passed / 0 failed
  / 2 ignored measured workspace stack head (loop 39
  baseline 1369); fmt --check clean on the CI package list
  (agents-protocol excluded); clippy workspace: the same
  2 pre-existing warnings remain (providers cli.rs
  redundant reference, core provider.rs
  items-after-test-module), none introduced. Real
  4-provider dogfood NOT claimed in loop 40 (provider key
  absent from coordinator env); parent must run the real
  Claude/Codex/OpenCode/Pi `xxx` gate outside `.dogfood`
  before shipping. Owner/design/external list unchanged.
- Loop 39 (2026-12-17, merged to main `fdf74f8` through PR #533, 10 units
  + docs): daemon outbound rollback exact + WAL
  journal_size_limit/checkpoint busy surfacing + EventBus
  clone outside lock; provider kill-group-before-stdin-lock,
  bounded detached sends (cap 128, excess drops frame and
  kills child), OpenCode shutdown not queued behind spawn;
  subprocess drain abandon (poll deadline, stored cleared) +
  timeline corrupt row/text fail-closed; plugin git local
  config denylist extended + manifest name/description/
  media/build caps; tea login host port/fragment parse,
  per-session forge cap 2 + global 8, auth store load caps +
  externalSubject revalidation on redeem; one
  `agent_wire_json` projection for daemon/CLI local/MCP local
  fork (published-contract shape change, documented);
  autoArchive + CLI create idempotency-key parity, schedule
  timezone-alone retime, MCP inheritance honesty; workspace
  relative path canonicalized at create (CLI/RPC/MCP local —
  dogfood39 `cwd: "."` bug); ServerFeatures table + drift
  tests, rpc-index error codes, daemon-client home rules,
  exit 141 docs. Tests 1369 passed / 0 failed / 2 ignored
  measured workspace stack head; clippy workspace: 2
  pre-existing warnings remain (providers cli.rs redundant
  reference, core provider.rs items-after-test-module), none
  introduced. Real 4-provider dogfood NOT claimed by the
  coordinator in loop 39 (provider key absent from
  coordinator env); parent/sibling must run the real gate
  before shipping. Owner/design/external list unchanged.
- Loop 38 (2026-12-17, stacked on main `c3fd057`, 10 units
  + docs): loop-37 backlog done — Cow provider specs (no
  registry `Box::leak` reload growth), schedule id collision
  retry, observer non-UTF8 names + O(subtree) removal,
  shared log sanitize, OpenCode excerpt budget, byte-budget
  without serialize-to-measure; plus audit units: Debug
  secret redaction, CLI EPIPE/caps/plugin-init symlink,
  sqlite chmod-before-open + HTTP chunk/header strictness,
  canonical_json single-buffer + docs link-check CI.
  Tests 1354 passed / 0 failed / 2 ignored measured
  workspace stack head. Real 4-provider dogfood NOT run in
  loop 38 (provider key absent from coordinator env);
  parent must run the real gate before shipping.
- Loop 37 (2026-12-17, stacked on main `c35b7d0`, 13 units
  + docs): loop-36 backlog done — registry refresh
  fingerprint skip + coalesce, timeline mirror row/byte
  cap, global outbound budget (256 MiB daemon-wide),
  workspace.list parallel forgeWeb derivation, finish
  observers grouped per host, `workspace status` CLI;
  plus audit units: unborn git repo status + porcelain
  honesty, redaction gaps (secretKey-class, all-URL
  userinfo/params, Basic/env-assignment/token prefixes)
  + provider error redaction, provider child PATH
  sanitize + trusted daemon exec, bounded doctor probe,
  hosts.json semantic load validation, rewind/fork
  sqlite load-error propagation, smoke readiness
  waits for local-credential (status fallback raced it). Tests 1347 passed /
  0 failed / 2 ignored measured workspace stack head;
  clippy workspace clean after the status-CLI doc fix.
  Real dogfood on main `c35b7d0` (scratch outside
  `.dogfood`, model `xxx`): Claude/Codex/OpenCode/Pi
  file-edit PASS 4/4 — this also covers the loop-36
  real gate left unproven then.
- Loop 36 (2026-12-17, merged to main `c35b7d0` PR #493-498, 5 units
  + docs): forge trusted-exec `e413408` (gh cloud token
  scoped to github.com, self-hosted/GHES secret-stripped,
  untrusted exec fail-closed, plugin git plaintext
  http/git rejected off loopback, redaction expanded);
  auth/channel/limiter `b8424f4` (wide channels closed on
  attenuate, sleep backoff before permit, blank prompts
  rejected); bounds `a6f8c41` (git queue deadline/cap,
  skill tree caps, plugin callback rate limit, MCP byte
  budget); surface honesty `f42a6d9` (MCP startup identity,
  forge checksError, routed code preservation, stop shape,
  logs limit bound); cli/examples parity `4bc110c`
  (create/run parity flags parsed before routing,
  ls/workspace ls --background, example settings
  fail-closed, tool inputSchema object check, MCP
  readOnlyHint/destructiveHint annotations). Tests 1336
  passed / 0 failed / 2 ignored measured workspace stack
  head; fmt --check clean on all crates except
  agents-protocol (policy exclusion); clippy workspace
  --all-targets clean. Real 4-provider dogfood NOT proven
  this loop: provider key absent in this run, so no
  Claude/Codex/OpenCode/Pi file-edit gate was run;
  mock/smoke checks pass. Do not claim loop 36 real-key
  proven until that gate is rerun with a key.
- Loop 35 (2026-12-17, merged to main `7912ada` PR #486-492, 6 units
  + docs): OpenCode HTTP error bodies surfaced (500 excerpt
  incl. upstream 410) + Claude denial-then-recovery no longer
  fails turn; outbound min-frame charge (empty Pong flood)
  + global long-RPC cap 64; turn abort guard on drop +
  provider pending cap/RAII/duplicate-id + Codex
  request_timeout; host-link channel-close fails pending +
  idle-only eviction, trusted ssh/kill, git env strip,
  truncated-stdout fail-closed; state preservation
  (hosts/finish-subscriptions unknown fields + version/cap
  guards, auth duplicate-id fail-closed, sqlite no-create
  checkpoint + zero-byte migration, atomic temp create_new);
  wire-code taxonomy on skills/forge/config RPCs, CLI stdout
  EPIPE exit 141, daemon/MCP prefixed exits, examples
  hardening. Tests 1300 passed / 0 failed / 2 ignored
  measured workspace stack head. Real dogfood model `xxx`,
  cwd outside `.dogfood`: Claude/Codex/OpenCode/Pi file-edit
  exact CLAUDE35/CODEX35/OC35/PI35 exit 0; Claude
  Bash-denied then Write recovery REC35 exit 0, denial-only
  still permission_blocked exit 1; OpenCode 500 now carries
  body excerpt.
- Loop 34 (2026-12-17, merged to main `42e6858` PR #479-485, 6 units
  + docs): host-link pending-after-close + RAII Drop panic;
  cron Feb29/impossible-date, wait cap, deterministic lists;
  project-dir cap, terminal sanitize, non-UTF8 env fail-closed;
  MCP routed notify scope, Claude idle-death respawn, workspace
  long RPCs; retired-client prune, parallel teardown, weak
  per-id maps, checked timeline seq, collision-free ids;
  wire_code taxonomy single source + CI/Docker pins.
  Tests 1273 passed / 0 failed / 2 ignored measured workspace
  stack head. Real 4-provider dogfood rerun in loop 35 (below).
- Loop 33 (2026-12-17, merged to main `972d198` PR #474-478, 5 units
  + docs): plugin-examples strict settings `98c02b1`
  (wrong-typed settings fail closed, dead plugin.ping
  handlers removed); routed bad-model `e7a7ed0`
  (session-open failure settles error turn_failed routed
  and local, no stuck initializing); MCP validator
  `3b40f8c` (UTC-only timezone, blank optional strings,
  byte-length keys); examples/DX `73c368c` (runnable
  embedded + daemon-client examples, install/pairing/MCP/
  docker guides, publish hygiene); core drop + CLI help
  `6160494` (dropping AgentsCore stops background workers,
  help truth). Clippy workspace clean measured on main
  and stack head. Tests 1233 passed / 0 failed / 2 ignored
  measured workspace stack head. Real dogfood: routed
  bad-model retest settles turn_failed; embedded example
  and daemon-client exercised against scratch daemon;
  4-provider file-edit gate run by parent dogfood slice.
- Loop 32 (2026-12-17, merged to main `34b1a6e` PR #463-472, 10 units
  + docs): security `31ffb5c` (worktree slug containment,
  Bearer/sk- redaction, secret-env denylist, read-view
  redaction, git URL scheme, gh repo pinning); rpc strict
  `3dbad88` (skills selection strict, re-hello attenuation,
  plugin envelope types, MCP config unknown fields);
  durability `2d1e30f` (fail-closed queue dispatch/receipts,
  timeline persist surfacing, IMMEDIATE sqlite tx); state
  `a3abac0` (unknown-field preserve for agent/schedule/auth,
  identity quarantine, downgrade version guards, DB
  migration preflight, save rollback); cancellation
  `bc69d11` (RAII pending/waiting guards, plugin write
  poison, single host-link close path); schedule `4038167`
  (load cadence/identity validation, admission headroom,
  bounded run text); mcp/cli parity `c808456` (create_agent
  thinking/system/mcp/feature fields, create_workspace
  worktree fields, secondary reload coverage, schedule
  validator sync, clean EPIPE exit, CLI --thinking);
  examples `7123db6` (bounded capture, dedupe-after-success,
  settings RMW locks, tunnel probe/close, webhook headers);
  perf `c3c9b97` (precomputed list counts, indexed merge).
  Tests 1227 passed / 0 failed / 2 ignored measured
  workspace; clippy workspace clean after fixes.
  Real dogfood: 4 providers Claude/Codex/OpenCode/Pi
  file-edit exact `CLAUDE32`/`CODEX32`/`OC32`/`PI32`,
  model `xxx`, exit 0 PASS; CLI --thinking create/run
  exit 0 and worktree slug escape rejected exit 2 PASS.
- Loop 31 (2026-12-16, merged to main `511ba03` via PR #456-462; stacked on `6701215`, 6 units):
  schedule maxRuns `d82bf82` (durable counter and settle
  transitions); archived/timeline `b17aaa1` (archived agents
  refuse prompts, timeline fallback merges and skips unknown
  rows); workspace idempotency `1af45ba` (restore/archive
  partial-failure retry and complete idempotency hashes);
  cli parity `7a1b102` (CLI/daemon/MCP parity — home env,
  SIGPIPE, not-found codes, workspace action, MCP key
  validation); daemon bounds `6c185ef` (pre-auth WS cap,
  fan-out/auth/forge caps, checked seq, bounded final_text);
  rpc honesty `5e64464` (strict optional fields, secret
  redaction, durable deletes, stop/revocation generation
  guards).
  Tests 1213 passed / 0 failed / 2 ignored measured workspace.
  Real dogfood: 4 providers Claude/Codex/OpenCode/Pi file-edit
  exact `CLAUDE31`/`CODEX31`/`OC31`/`PI31`, model `xxx`, PASS;
  routed/secondary archive/delete not-found exit 3
  `agent_not_found` PASS.
- Loop 30 (2026-12-16, merged to main `6701215`; stacked
  on `e3c9df4`, 8 units):
  daemon bounds `ec8d679` (malformed hello rejects, array and
  notification bounds); plugin tunnel/git `65ab647` (reserve
  tunnel exposures, block git subsection exec keys, harden ssh
  and forge gates); provider lifecycle `edabe0a` (full-access
  auto-reply, idle steer guards, fork and stop-reason outcomes,
  Codex mode respawn); core concurrency `085c0d5` (serialize
  start/stop lifecycle, corrupt-record and finish-observer
  claims); host-link/daemon `3e406c1` (settle-RPC deadlines,
  shared channel budget, plugin reload serialization, lagged
  fan-out close); cli/mcp parity `5553ff5` (routed/local parity,
  json usage errors, doctor missing-env); dispatch durability
  `d219980` (dispatch durability, lock ordering, orphan
  children); p2 clusters `35cd373` (stale-resume, turn claims,
  registry eviction, WAL checkpoint, auth tombstone).
  Tests 1160 passed / 0 failed / 2 ignored measured workspace.
  Real dogfood: 4 providers Claude/Codex/OpenCode/Pi file-edit
  exact content, model `xxx`, PASS; host update exit 3,
  schedule list, and json usage real checks PASS.
- Loop 29 (2026-12-16, merged to main; main head `e3c9df4`
  before the loop 30 stack): plugin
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
  done in loop 30 (above).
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
  committed.
- Main is `0a00e3e` (loop 79 merged PR #952-#960;
  loop 78 merged PR #943-#951).
- Tests: measured count in the Loop 80 bullet above
  (loop 79 measured 2271 passed / 0 failed / 2 ignored
  at its head).
  Contract tests: 410 passed / 2 ignored (measured loop 10).
  Clippy runs in CI as an advisory job (`continue-on-error`);
  the workspace is clippy-clean at the pinned toolchain and
  gating the job is an owner decision below.
- Providers proven live end-to-end: Codex AppServer, Claude Code
  interactive, OpenCode serve, Pi RPC, ACP generic, custom
  `extends` providers, mock. Dogfooded: daemon auth/pairing,
  MCP, plugins, skills, forge, hosts, schedule execution,
  workspace/worktree, fork/rewind, provider-switch, idempotency,
  CLI-through-daemon routing.
- Plugin examples suite in `plugin-examples/` (10 examples:
  reference-python full-feature, webhook-notify, auto-check,
  git-tools, usage-quota, provider-template, worktree-git,
  tunnel-ssh, notify-shell, echo-python minimal) plus
  `agents plugin validate|init`.
- De-Paseo done for internal names: crate `agents-protocol`,
  `AGENTS_CORE_*` env primary, `agents-core.db`/`.pid`,
  `agents-plugin.json`, `agents.*` labels/wire — all with legacy
  `paseo` aliases read/migrated. Remaining `paseo` grep is
  mostly contract-test wire fixtures, compat-alias code, and
  LICENSE/NOTICE origin attribution (kept deliberately,
  Apache-2.0; maintainer quangdang46, origin source Paseo).
- Open issues: #1 provider proof, #3 connected hosts/relay,
  #4 kernel split/converge remainder.
- Loop 24 was paused, then resumed 2026-12-15 and shipped
  (see `PORTING_STATUS.md`); it was not cancelled. Its
  residuals were carried into later loops.

## Next implementable units (no owner decision needed)

Plugin reload is done (explicit `plugin.reload` RPC+CLI in
loop 29, config/manifest re-read + source re-resolve;
concurrent reloads serialized in loop 30) and is no longer
listed here. The `workspace.create` gate and connected-host
producer enforcement items need owner confirmation and live
in the owner section below, not here. Remaining:

1. Continue new-angle audits (docs-vs-code, security, dogfood)
   and ship any real non-owner unit found; one unit per PR.
   Main is `0a00e3e` (loop 79 merged PR #952-#960;
   loop 78 merged PR #943-#951). Real 4-provider gate
   history, precisely: not proven at ship time for loops
   45-57, 62, 63, and the already-merged portion of loop 64;
   loops 58-61 shipped under the owner's waiver scoped to
   that held stack; the loop 64 remainder shipped after a
   gate PASS on its head; later batches carry their own
   gate evidence in Current state (the loop 67 bullet
   records none claimed by its implementer) — do not
   generalize any of it. Audit residual L4 is closed (CLI
   ignored-frame budget, loop 62) and L5 is narrowed (latent
   unbounded helpers deprecated, no production caller;
   deletion is owner-gated on the contract vectors, see
   the owner list). See Current state for the owner-review
   numbers and open scope questions. Owner items added
   since loop 63: the host-link deadline-exemption ceiling
   (owner number), finish-notification 'following' (owner
   fork), the JSONL wholeTurns window (owner confirmation),
   and the registry scan cap (owner over-cap call). The
   managed-files rename migration is done (loop 65:
   `.agents-managed-files.json` primary, legacy
   `.paseo-managed-files.json` read-fallback and removal on
   sync/retire) and is no longer backlog. The rest of the
   owner/design/external list is unchanged.
2. Stretch items from the loop 59 proposal, if still real
   on re-check (verified 2026-12-21): forge `glab`/`tea`
   explicit-host pinning for facts/PR ops (GitHub pinning
   and GitLab/Gitea host probes exist; pinning facts/PR
   ops to explicit hosts and real proof need
   authenticated CLIs); Gitea `actions_runs` wire into
   facts (client method exists, library-only today);
   `wss://` private-CA/SPKI pin (no support in tree);
   `log.file` sink + rotation (`log.file.path`/`log.level`
   are stored-no-consumer today); real pagination for
   grandfathered over-cap queues (cursor sync and honest
   oversize invalidation exist; row paging does not);
   delete the deprecated latent full-materialization
   helpers once the contract vectors stop exercising
   them as oracles (L5 narrowed in loop 62; L4 closed) —
   owner-gated, see the owner list below.
   Timeline `wholeTurns` pages are capped at 64MiB
   wire-estimated by owner decision (loop 59); the JSONL
   degraded fallback's page is uncapped (owner scope
   question in Current state).

## Owner / design decisions (do not invent)

Summarized to maintainer 2026-12-13, still open (unchanged in loop 37):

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
- Timeline retention, agent/schedule caps, mirror RAM
  policy, queue cap value, stall/total-turn deadlines,
  and the everyMs floor shipped in loops 58-59 (owner
  defaults and in-loop chosen numbers in Current state;
  the chosen numbers await owner review, not a design
  decision). Still unsettled: workspace count caps,
  plugin clone disk cap, grandfathered queue pagination
  (row paging; cursor sync and oversize invalidation
  exist).
- File observation macOS/Windows native, 250k cap.
  Linux inotify/health, git-dir canary, and the
  setup-timeout ladder landed (loop 59 unit 8; setup
  deadline 30s chosen in-loop, owner review).
- Loop 59 scope questions awaiting the owner: cap the
  JSONL degraded fallback's `wholeTurns` page; prune
  retired provider clients on the `delete_agent_gated`
  path (today: idle-collect/archive only); kernel-crate
  definition-only pubs (~44, TS-ported contract surface)
  outside the agents-core dead-pub drift scope; F1
  residual — a per-gate claim signal in core so
  `workspace_agent_abort_queued` drops its pre-claim
  200/300ms sleeps.
- Clippy as required CI gate: CI runs clippy advisory
  (`continue-on-error`) and the workspace is
  clippy-clean at the pinned toolchain; gating the job
  is the open decision.
- Release channel (prebuilt binaries / crates.io / image /
  source-only), Discord link.
- `agents-protocol` fmt exclusion permanence, CoreConfig
  gates wire-vs-remove, deeper trim of
  the four large contract docs. (Dead public wrappers in
  `agents-core` were removed in loop 59 unit 9 and are
  drift-guarded.)
- File logging `log.file` rotation/retention.
- Fork handoff-seed/checkpoint, attachment storage/capability,
  workspace icon upload format/caps.
- `workspace.create` permission gate intent (above).
- Added since loop 63: registry scan cap (the owner
  over-cap call: fail-closed vs partial load); JSONL
  wholeTurns window (gap+wholeTurns behavior change needs
  owner confirmation; the JSONL degraded fallback's page
  cap scope is the loop 59 question above); host-link
  deadline-exemption ceiling (owner-chosen number);
  finish-notification 'following' (owner fork); L5 latent
  full-materialization helper deletion, gated on the
  contract vectors stopping exercising them as oracles.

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
  the exact new head before merging. Rust CI triggers on
  `crates/**`, `docs/**`, README/SECURITY/PORTING/REMAINING/
  PORTING_STATUS, `plugin-examples/**`, `examples/**`, and
  `scripts/smoke.sh` (push and pull_request; drift-guarded),
  so a status-docs-only PR runs it; a config-only PR may
  still not — read the checks that did run, e.g.
  GitGuardian, then merge. Delete PR branches; remote ends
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
