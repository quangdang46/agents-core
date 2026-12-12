# PORTING_STATUS.md — agents-core (fresh snapshot, 2026-12-12)

This repository is a fresh snapshot continuing in its own direction.
It was created from the legacy repository's `main` tree at
`4b7f6f172` as a single initial snapshot commit, to separate the
project history from the upstream Paseo contributors list. License
attribution is retained in `LICENSE` and `NOTICE`: Paseo-derived code
is Copyright (c) 2025-present Mohamed Boudra, Apache License 2.0;
third-party components keep their licenses; no Paseo trademark
endorsement is claimed.

`main` is the only branch and the single mainline. Every PR targets
`main`; short-lived branches are deleted after merge. No UI, no
TypeScript tree, no `rust/` folder: 36 crates under root `crates/`
(`agents-core`, `agents-cli`, `agents-daemon`, `agents-host-link`,
`agents-mcp`,
`agents-plugins`, `agents-providers`, `agents-store`,
`agents-timeline`, `agents-host`, `agents-fs`,
`agents-forge`, `agents-tasks`,
`agents-schedule`, `agents-js`,
`agents-tools`, `agents-plugin-contract`,
`agents-cli-format`, `agents-hub`,
`agents-provider-model`, `agents-checkout`,
`agents-terminal`, `agents-highlight`,
`agents-workspace`, `agents-git`,
`agents-agent-model`, `agents-frame`, `agents-collection`, `agents-text`, `agents-activity`, `agents-session`, `agents-config`, `agents-media`, `agents-identity`, `agents-compat`, `paseo-core-protocol`).

## Verified at snapshot

- Baseline before snapshot: `cargo test --workspace --locked` —
  **575 passed, 0 failed, 2 ignored** (pre-existing opt-in TS
  cross-read fixtures). Kernel contract tests: 413 passed.
- CI gate rule: always read CI before merging; clippy is advisory
  (`continue-on-error`) and failing, not claimed as passing.
- `target/` is cleaned after every build/test cycle and before every
  push; no `target/` in the snapshot, none tracked.

## Historical work (legacy repository numbers)

Historical PR/issue numbers below refer to the deleted legacy
repository, not to issues in this repository.

- Legacy PR #6: Rust port, UI removal, SQLite write path.
- Legacy PR #11: consolidate `rust/crates/*` into root `crates/`.
- Legacy PR #9: daemon auth/pairing (required by default,
  local-credential 0600, paired credentials, bcrypt password,
  permission-gated RPCs, non-loopback fail-closed).
- Legacy PR #13: Codex AppServer protocol fixes; CLI not logged in,
  so AppServer is not a registry default.
- Legacy PR #15/#23: skills sync engine and operations.
- Legacy PR #17: headless Docker image + CI build.
- Legacy PR #19/#21: GitHub forge read-only client; ETXTBSY flaky fix.
- Legacy PR #28: status refresh. Test count reached 575/0/2.

## Open work migrated to this repository

Open legacy issues were recreated in this repository with this
old-to-new mapping: providers authenticated proof legacy #12 -> #1,
plugin runtime legacy #24 -> #2 (decided: any-language process plugin
over stdio JSON-RPC, not Node/WASM), connected hosts/relay legacy
#25 -> #3, kernel split/converge legacy #26 -> #4, and skills
controller/transaction legacy #27 -> #5. Snapshot commit:
`c632288bd43b4249c74c5cd69961610a8085f9f9` (author/committer
quangdang46). Contributors API after snapshot: only quangdang46;
collaborators: only quangdang46.

## Plugin runtime (issue #2, decision B)

Any-language process plugins landed in `crates/agents-plugins`:
manifest `command` argv spawned directly (no shell, no Node),
newline-delimited JSON-RPC 2.0 over stdio, `initialize` handshake,
tools/hooks, permission gating (manifest ∩ operator grant; caller
session must hold tool permissions; host callbacks gated), timeouts,
crash status + auto-restart/manual restart, bounded stderr logs,
clean shutdown. Daemon RPCs `plugin.list/logs/tool.call/restart`
behind `server_info.features.pluginRuntime`; CLI `agents plugin
ls|call`; example `plugin-examples/echo-python` (Python stdlib). The
TypeScript plugin API is deliberately incompatible (see
`docs/plugins.md`); the 8 TS server examples were deleted. Tests:
**584 passed, 0 failed, 2 ignored** (baseline 575/0/2); kernel
contract 413 preserved. Notification dispatcher landed later:
`host.notification.send` validates title/level, dedupes by
`dedupeKey` (60s), rate-limits per plugin (30/min), and fans a
`plugin.notification` frame to admitted `daemon.read` sessions.
Plugin settings storage landed later: per-plugin JSON object at
`plugin-settings/<id>.json` (atomic, 0600, 64 KiB cap),
`host.settings.get/set` gated by daemon.read/daemon.manage,
operator seed from config written once, daemon
`plugin.settings.get/set` RPCs. Git install source landed later:
`source: "git"` with `url`/`ref`/`subdir` clones into
`plugin-installs/<id>`, fetches and checks out the pinned ref (or
remote default branch) on each start, argv-only git with prompts
disabled, embedded-credential URLs rejected, changed-origin or
dirty installs error instead of resetting. Usage-source contributions landed later: plugins declare
`usageSources` at initialize, `plugin.usage.check` returns one
settled report (host stamps pluginId/sourceId, caller and plugin
grants both checked), daemon `plugin.usage.check` +
streaming `usage.list_reports` RPCs. Tunnel-provider
contributions landed later: plugins declare `tunnelProviders`
at initialize, host mints exposure ids and validates targets,
`plugin.tunnel.status/open/close` return settled objects with
host-stamped ids, caller and plugin grants both checked,
daemon status RPC is `daemon.read` and open/close are
`daemon.manage`. Worktree-manager contributions landed later:
plugins declare `worktreeManager` capabilities at initialize,
create always available and remove/restore gated on the
advertised capability, request path validated before the
call, caller and plugin grants both checked, daemon
`plugin.worktree.*` RPCs are `daemon.manage`. Workspace
creation later routed through managers on request:
`workspace.create` with `kind: "worktree"` +
`worktreeManagerPluginId` requires `daemon.manage`, calls the
manager first, and records the workspace at the settled path
with `worktreeRoot` and plugin provenance metadata; manager
failure creates no record. Provider contributions landed later: plugins
declare `providers` at initialize (`hasStatus`/`hasCatalog`
capability gates), `plugin.provider.status/catalog` return
settled objects with host-stamped ids, catalog `models`/`modes`
arrays validated and passed through, caller and plugin grants
both checked, daemon `plugin.provider.status/catalog` RPCs are
`daemon.read`. Provider session execution landed later as an
operator surface: `hasSession` providers run one settled
`plugin.provider.session.run` (host-minted session id, validated
prompt/cwd/model/mode request, daemon RPC is `daemon.manage`);
it creates no agent record and contributed providers do not
join the built-in registry or agent lifecycle. Not yet:
registry install (no registry protocol/hosting settled in docs).

## Skills controller (issue #5)

Single-writer `SkillsController` with filesystem transaction
(capturing → converging, crash recovery with byte-for-byte rollback,
foreign transaction dirs untouched), selection persisted at
`agents.skills.selection` (raw JSON, coerced on read; legacy
top-level `skills.selection` importable), confirmation required for
removals, selection retained on uninstall, startup auto-update
(adds/updates only). Daemon RPCs `agent.skills.get_status`
(daemon.read) and `reconcile/uninstall/save_selection/
import_legacy_selection` (daemon.manage) behind
`server_info.features.skills`. Bundled skill content is
operator-supplied (`AGENTS_SKILLS_SOURCE` or
`<core-home>/skills-source`); old Paseo skill texts not re-shipped.
Tests: **602 passed, 0 failed, 2 ignored**; kernel contract 413
preserved.

## Connected hosts, registry slice (issue #3)

Persistent server identity, `hosts.json` registry (0600, credential
never in read views, producer/source-key semantics, identity
pinning with explicit replacement), `host.*` RPCs behind
`hostRegistry` feature flag, `agents host ls|add|remove`. Physical link slice landed next: WebSocket connector, hello/auth,
capability + pinned-identity + self checks, `host.probe`, allowlisted
`host.call` forwarding with caller-permission intersection.
The link manager then moved below the daemon into
`crates/agents-host-link` (pure move, daemon re-exports it) so MCP
`serverId` routing can share one physical link per registration.
MCP `serverId` routing landed next for `list_agents`,
`create_agent`, `cancel_agent`, `archive_agent` (mapped allowlisted
RPCs, unknown id errors, no local fallback; remote prompt
explicitly not routed yet). Workspace RPC slice landed next:
daemon `workspace.list` / `workspace.create` (omitting `projectId`
opens the project rooted at `cwd`), allowlisted for forwarding,
and MCP `list_workspaces` / `create_workspace` route by `serverId`.
Remote prompt slice landed next: daemon `agent.prompt` acknowledges
acceptance at once (unknown agent errors before acceptance),
allowlisted for forwarding, and MCP `send_agent_message` routes by
`serverId`. Durable finish-notification observation landed later:
routed create/send accept `notifyAgentId`, intent persists in
`finish-subscriptions.json` (0600, coalesced, resumed after
restart), destination `agent.list` polling dispatches one notice
into the caller queue on settle/missing, three failed attempts
report status unknown, removed registration reports
unavailability, definitely-unsent prompts withdraw intent. Reconnect/backoff +
keepalive landed next: transient connect failures retry with capped
exponential backoff (auth/self/changed-identity do not retry),
per-registration connect gate, keepalive ping with inbound-frame
timeout, explicit pong replies on both link and daemon sides.
SSH transport slice landed next: `ssh` target kind validated by
the kernel URI parser at registration; the link spawns a fresh
OpenSSH process per physical link (`-W` stdio forwarding,
BatchMode) and runs hello/auth + allowlisted forwarding over the
pipe, killing the process when the link dies. Grant-intersection slice landed next: forwarded calls check the
required permission against caller grants intersected with the
link principal's `server_info` grants before sending any frame.
Destination-side virtual-session channel admission landed next:
`connectedHosts` + `hostMultiplexing` feature flags, channel
envelopes admitted as isolated virtual sessions under the physical
principal with envelope-attenuated grants (64-channel cap, grant
change closes the channel, explicit close releases it), channel
replies/fan-out wrapped in the envelope, and the host link rides
one channel per effective grant set when advertised. Relay
remains a later slice.

## Kernel split (issue #4)

Timeline/queue modules (10 files, 100% renames) moved from
`paseo-core-protocol` to `crates/agents-timeline`;
`paseo-core-protocol` re-exports them, `agents-store` depends on the
new crate directly. Kernel contract count identical: 413 passed
(415 listed with 2 ignored). Host/relay domain split next into
`crates/agents-host` (11 modules, pure renames, counts
identical). Filesystem domain split next into
`crates/agents-fs` (`atomic_file`, `path_utils`,
`project_dir_name`; pure renames), and `agents-core` converged its
duplicate atomic JSON writer onto the kernel implementation (unique
temp names, Windows rename retry). `project_dir_name` later
converged onto the kernel implementation with on-disk migration:
registry load moves legacy-named record files (`C--work-app`) to the
canonical kernel path (`C-work-app`), canonical records win over
legacy duplicates, and stale duplicates are removed. Forge domain split next into `crates/agents-forge`
(`branch_slug`, `git_remote`, `forge_web`, `gitea_status`; pure
renames, contract count identical). The divergent duplicate git-remote/branch-slug copies in
`agents-core` later converged onto this crate (kernel semantics:
50-char slugify limit, lowercase-only slug validation, explicit
remote ports parsed). Tasks domain split next into
`crates/agents-tasks` (`task_graph`, `background_work`,
`workflow_machine`; pure renames, contract count identical).
Schedule leaf split next into `crates/agents-schedule`
(`cadence`, `cron_expression`; pure renames, no dependencies).
JS semantics leaf split next into `crates/agents-js`
(`js_text` from the store kernel, `js_date` from the protocol
kernel; pure renames, only `serde_json`). `schedule_cron` then
moved into `crates/agents-schedule` (depends only on the JS
leaf), completing the schedule domain. Tools/policy domain split
next into `crates/agents-tools` (`agent_labels`,
`paseo_tool_policy`, `tools_config`,
`unattended_permission_policy`, `tool_name_normalization`,
`paseo_tool_presentation_detail_sections`; pure renames, only
`serde`/`serde_json`). The duplicate cron parser/next-run/everyMs
conversion in `agents-core` later converged onto
`agents-schedule` (kernel semantics: month/day names and
day-of-week 7 invalid, intervals cron boundaries would change stay
rolling). Plugin domain split next into `crates/agents-plugin-contract`
(8 modules: registry, frame, provider options, refs, overview,
session identity, source reference, update preview; pure renames,
only sibling-kernel import paths edited, contract count
identical). CLI domain split next into `crates/agents-cli-format`
(7 modules: dispatch, duration, output, project/provider/workspace
rows, table; pure renames, JS-text imports point at the JS leaf,
contract count identical). Hub domain split next into
`crates/agents-hub` (5 modules: failure advice, origin,
problem, run inputs, starter agent; pure renames, JS-text
imports point at the JS leaf, contract count identical).
Provider domain split next into `crates/agents-provider-model`
(7 modules: history plan/timestamps, model normalize, options,
snapshot codec, usage env, stale session error; pure renames,
JS imports point at the JS leaf, contract count identical;
`provider_switch_handoff_context` stays because it depends on
`activity_curator`). Checkout domain split next into
`crates/agents-checkout` (4 modules: change-request
checkout, checkout error/git utils/status projection; pure
renames, JS-text import points at the JS leaf, contract count
identical). Terminal domain split next into
`crates/agents-terminal` (12 modules: capture, input
mode/key, palette + ownership, profiles, replay, restore,
serializer, size ownership, stream frame, subscription key;
pure renames, only `serde`/`serde_json`, contract count
identical; pure helpers only, PTY execution stays a UI concern).
Highlight domain split next into `crates/agents-highlight`
(3 modules: colors, parsers, themes; pure renames, only
`serde_json`, contract count identical; rendering stays a
UI-consumer concern). Workspace domain split next into
`crates/agents-workspace` (10 modules: workspace
automation gate/bootstrap dedupe/git metadata/labels/registry
model/script runtime store/service env, worktree create
input/errors, and `sha256` which only workspace git metadata
used; pure renames, forge/JS imports point at sibling leaves,
contract count identical). Git domain split next into
`crates/agents-git` (4 modules: metadata event rules,
process policy, quoted path, rev-parse path; pure renames, only
`serde`/`serde_json`, contract count identical). Agent domain
split next into `crates/agents-agent-model` (15 modules:
archive, attention, configuration, deep link, hook state,
message, metrics, state bucket, title, create-agent, lifecycle;
pure renames, JS/tools imports point at sibling leaves, contract
count identical). Remaining domains split one at a time. Text/data domain split
next into `crates/agents-text` (10 modules: base64 codec,
display model, duration, error utils, JS scanner, JSON
render/sanitize, scan slice, text match, YAML stringify; pure
renames, JS-text imports point at the JS leaf, contract count
identical). Collection/data domain
split next into `crates/agents-collection` (8 modules:
collection query/reducer, versioned collection, sortable pager,
pagination cursor, fetch page, record patch, shallow equal; pure
renames, JS-text import points at the JS leaf, contract count
identical). Frame domain split next
into `crates/agents-frame` (4 modules: binary frame demux,
diff batches/frame, file-transfer frame; pure renames, sibling
imports point at host/terminal/plugin/JS leaves, contract count
identical).
 Activity domain split next into `crates/agents-activity` (7 modules: ACP tool-call detail, activity curator, stream coalescer, timeline content, Claude hook activity, provider-switch handoff context, tool-call parsers; pure renames, JS/tools/store imports point at sibling leaves, contract count identical).
 Session/message domain split next into `crates/agents-session` (11 modules: client message id, finish notification, message defaults, notification preferences, prompt attachments, relationship retry, report tracker, sequence state, session admission, subscription replies, system prompt; pure renames, JS/tools imports point at sibling leaves, contract count identical).
 Config/environment domain split next into `crates/agents-config` (11 modules: config environment, hook settings, launch wrap, listen, npm source, option controls, pairing format, physical socket, runtime MCP config, server path utils, skill selection; pure renames, JS/git imports point at sibling leaves, contract count identical).
 Media/usage domain split next into `crates/agents-media` (5 modules: audio utils, image dimensions, legacy usage icons with their SVG assets, source row, usage presentation; pure renames, JS-text import points at the JS leaf, contract count identical; rendering stays a UI-consumer concern).
 Identity domain split next into `crates/agents-identity` (3 modules: project key, repository directory, resolve workspace id; pure renames, forge/git imports point at sibling leaves, contract count identical).
 Compat/test-util domain split last into `crates/agents-compat` (4 modules: legacy rewind epoch, send-while-running stuck test utils, temp GitHub repo, test-utils platform; pure renames, only `serde_json`, contract count identical). `paseo-core-protocol` now contains only `lib.rs` re-exports of the split kernel crates plus its contract tests.
 Cleanup after the last split: `paseo-core-protocol` dropped its now-unused `rusqlite`/`serde` dependencies (`serde_json` is dev-only, for contract tests) and the root workspace dropped nine unused `agents-kernel-*` workspace-dependency entries; recorded in `CLEANUP.md`.

## Forge GitHub writes

Issue create/comment/close, PR comment/merge (merge|squash|rebase,
optional branch delete), checkout argv — argv-only via `gh`, mock
tested, no real writes in tests. Daemon RPCs `forge.github.*`:
read workspace.read, issue writes workspace.write, merge
daemon.manage, behind `forgeGithub` feature flag. Checkout
execution landed later: `checkout_pull_request` runs the argv in
a validated existing cwd (missing cwd errors, no daemon-dir
fallback), daemon RPC `forge.github.pull_request.checkout` is
`daemon.manage` because it mutates a working tree. GitLab client landed next (glab argv, mock-tested, `forge.gitlab.*`
RPCs), including merge-request checkout execution in a validated
cwd (`forge.gitlab.merge_request.checkout`, `daemon.manage`;
`glab` not present on the dev VM, so no real-CLI proof claimed).
Gitea client landed next (tea argv, mock-tested, `forge.gitea.*` RPCs),
including PR checkout execution in a validated cwd
(`forge.gitea.pull_request.checkout`, `daemon.manage`; `tea`
not present on the dev VM, so no real-CLI proof claimed).
GitHub change-request facts landed next: `pull_request_facts`
returns the open `forgeSpecific` envelope (forge tag, normalized
state, head oid/draft/review fields) with checks normalized to a
stable status plus trait constants (`manual`/`action_required`/
`warning`, raw status preserved) and an aggregate `checksStatus`;
daemon RPC `forge.github.pull_request.facts` is `workspace.read`.
GitHub polling landed next: `poll_pull_requests` reads every
retained target in one batched GraphQL request (aliases, dedupe,
cap 50, repo parts validated against query injection) against a
shared account-wide `PollBudget` retained by the daemon; below
the reserve it makes no request until GitHub's reset time and
targets report `budget_exhausted`. Daemon RPC
`forge.github.pull_request.poll` is `workspace.read`; poll facts
omit checks.
GitLab change-request facts landed next with the same envelope
shape (`forge: "gitlab"`, `opened` normalized to `open`, head
sha/draft/merge status, head pipeline normalized to a stable
status with the `manual` trait); daemon RPC
`forge.gitlab.merge_request.facts` is `workspace.read`.
Gitea change-request facts landed next with the same envelope
shape (facts-family tag `forge: "gitea"` even for
Forgejo/Codeberg, closed-plus-`merged` normalized to `merged`,
head sha/draft/mergeable; no checks fields, Actions status is
not read); daemon RPC `forge.gitea.pull_request.facts` is
`workspace.read` (`tea` not present on the dev VM, mock-tested,
no real-CLI proof claimed).

## MCP workspace tools + list_hosts

`workspace_status` (git branch/HEAD/dirty counts) and `run_script`
(named package.json script, validated before execution, capped
output, 120s timeout) implemented in the MCP executor; `list_hosts`
added to the catalog and executor (self serverId + registry views).
Browser-tab tools remain explicit UI-consumer errors. `serverId`
routing in MCP now shares the link manager below the daemon
(see Connected hosts).

## ACP resume + restart recovery

ACP `resume_session` now sends `session/load` with the persisted
session id (error propagates; orchestrator falls back to a fresh
session). Restart recovery resends the resume prompt to agents left
`running` by a crash (`agents.resumeOnStartup` default true,
`agents.resumePrompt` overrides; archived/background excluded).

## Remaining toward the GOAL

Full clean Rust headless core. Kernel split (#4) is complete:
`paseo-core-protocol` is a re-export shim plus contract tests;
converging duplicate `agents-core` logic onto the kernel leaf
crates continues one duplicate at a time (skill-selection
coercion now delegates to `agents-config`, JS trim
semantics; forge `normalize_host` delegates to
`agents-forge`; the four hand-rolled mode-0600 atomic
writes — host registry, daemon auth, finish subscriptions,
plugin settings — now delegate to the agents-fs private
atomic write, temp created owner-only and synced before
rename). The three `encodeURIComponent` copies converged onto
`agents-js::js_text::encode_uri_component`; the host-target
copy had escaped `*` (`%2A`) where JS keeps it literal, so relay
descriptions for server ids containing `*` now match JS. The
thirteen JS-whitespace copies converged onto `agents-js`
too; four had used Rust `char::is_whitespace`, which trims U+0085
NEL where JS does not. `strip_cwd_prefix` converged onto
agents-fs and the timeline-turn trigger/continues helpers onto
the canonical agents-timeline port (present-null `turnId` pinned in
contract tests). Dead duplicate helpers with no caller outside their own
tests (`DaemonPermission`, `UnattendedPermissionPolicy`,
`classify_mode_privilege`, `TaskGraph`, the timeline coalescer
copy) were deleted; the contract-tested kernel versions are the
single source (see `CLEANUP.md`). Agent-label reads now use the
kernel label policy too: parent ids are JS-trimmed with blank
reading as absent, and an open-tab label only detaches a child
with the exact value `"true"`. Cleanup continued: dead workspace
script runtime helpers and dead `RowRecord` fields deleted (see
`CLEANUP.md`), the daemon `agent.logs` default now uses
`DEFAULT_FETCH_PAGE` instead of a drift-prone literal, and
`PORTING.md` was refreshed as a historical map pointing here for
current truth. One `default_home` implementation now honors
`$AGENTS_CORE_HOME` for CLI, daemon, and MCP (the three copies
read only `$HOME`, breaking Docker `AGENTS_CORE_HOME=/data` when
the daemon ran directly). Timeline typed items vs kernel
JSON values and the message-queue source of truth are settled
internals, not blockers: queues and timelines live in `paseo.db`
(`docs/data-model.md`), JSONL is fallback/migration only. GitLab/Gitea polling has no settled batch shape
or budget in `docs/forge-providers.md`, so it is not implemented;
the facts RPCs are the read path. Plugin registry install and
relay/hub hosting wait on protocol/hosting decisions the docs do
not settle. Contributed plugin providers are an operator surface,
not yet in the built-in registry or agent lifecycle. The kernel
stream coalescer is wired into the live stream path:
`agents-core::stream_coalescer` adapts core timeline items
(`message_id`/`call_id`) to the kernel shape (`messageId`/`callId`),
the orchestrator run loop hosts the trailing-window timer, and
non-timeline / turn-terminal events flush buffered chunks first so
published order is preserved with bursts collapsed. CI formatting checks cover 35
of 36 crates; only the `paseo-core-protocol` re-export shim stays
excluded so contract diffs stay stable. WorkspaceGit status landed as the file-observation consumer:
`agents-core::workspace_git` reads one read-only snapshot
(`GIT_OPTIONAL_LOCKS=0` from the kernel checkout contract), shared
by daemon `workspace.git.status.request` (`workspace.read`, feature
`workspaceGitStatus`, host-link forwardable) and MCP
`workspace_status` (local shape unchanged, `serverId` routing
added). The Linux observer slice followed: inotify over
directories only with kernel git-metadata filtering, trailing
debounce, changed-snapshot-only `workspace.git.status.update`
fan-out gated on authenticated `workspace.read|hub.execute`
subscribed-all sessions, awaited unsubscribe barrier on
archive/stop, bounded polling degradation (watch failure/cap,
non-git, non-Linux), feature `workspaceFileObservation`.
Deferred from `docs/file-observation.md`: macOS/Windows native
inventory, `updateIgnore`, canary, health metrics, setup-timeout
ladder, 250k inventory cap. Pi resume plumbing landed: create and
resume share one spawn path, resume validates provider and handle
before spawning, launches `--mode rpc --session <handle>`, and
requires `get_state` liveness; `supports_session_persistence`
stays honestly `false` until new-session handle capture is proven
against a real Pi, and Pi remains outside the registry defaults.
Interactive providers (#1) are not registry defaults until proven
against authenticated real CLIs. Terminal/PTY and browser-tab
tools are deliberately not ported (UI concern).

Verified at `162d346` (PR #100): `cargo test --workspace`
**649 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

## Hub local slice: workspace title (Refs #3)

`workspace.title.set.request` is implemented: core
`set_workspace_title` persists the title override (`title: null`
clears back to `displayName`; a missing or blank `title` is
malformed, not a clear; unknown id is `workspace_not_found`), the daemon admits
`workspace.manage|hub.execute` per docs/hub.md so a hub.execute-only
principal titles without workspace.manage, and `server_info`
advertises `workspaceTitleSet`. This does not claim the Hub
relationship: enrollment, CLI login/connect, relationship store,
and wire hosting remain unported pending hosting decisions.

## PR #101-#110 and the Host/Origin batch

Verified at `0922dab` (PR #110): `cargo test --workspace`
**664 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

Landed since PR #100: JS number-to-string converged onto
agents-js (exponent formatting matched ECMAScript); typed service
principals (`device|service`, opaque external subject,
self-management guard) for the hub authority model; file
observation git-ignore exclusion pruning, external-gitdir
watching for linked worktrees/submodules, and debounce max-wait;
percent-decode converged onto agents-js (ssh form copy had left
`%XX` undecoded without a `+`); plugin manifest trim uses JS
semantics; docs mark the unimplemented metadata/provider-switch/
timeline-subscription/rewind RPCs as gaps. Security: the
non-loopback bind policy is enforced on the bound address, not
the host string, so `*.localhost` resolving off-loopback cannot
bypass the auth-disabled refusal or the fail-closed policy.

The next batch wires the Host/Origin handshake gate the docs
always claimed: Host allowlist (typed `daemon.hostnames`, alias
`allowedHosts`, `PASEO_HOSTNAMES`) and Origin check
(`daemon.cors.allowedOrigins`, `PASEO_CORS_ORIGINS`) at the
WebSocket upgrade, closing the foreign-browser owner-session
hole in `--unsafe-disable-auth` mode; one resolved-address
loopback predicate in agents-host; dot-segment resolution and
timeline `now_iso` converged onto agents-js; `source_row` moved
from agents-media to agents-timeline with `TimelineEntry` unified;
file observer setup re-read, drop-joins-watcher, and
polling-to-native retry after `git init`. Expected after that
batch merges: **671 passed, 0 failed, 2 ignored**.

Still deferred: macOS/Windows native file inventory, git-dir
canary, health metrics, setup-timeout ladder, rename topology
repair for a moved/recreated root in native mode, 250k inventory
cap. Owner decisions pending: upstream `CHANGELOG.md` + zh-CN
keep/delete, Discord link for templates, protocol fmt exclusion
permanence, dead public wrappers in agents-core.

## Rename topology + envelope batch

Verified at `8031955` (PR #117): `cargo test --workspace`
**671 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

This batch: runtime MCP pathname dot-segment resolution (an
internal `/x/../mcp/agents` URL no longer evades stripping);
host-link forwarded-frame envelope hardening (caller params
cannot override `type`/`requestId` to retarget a forwarded call
at a non-allowlisted RPC under the link principal's grants);
file-observation rename topology repair (moved-out/deleted
subtrees release watches, moved/deleted workspace or git root
restarts the watcher on the recreated root, queue overflow and
runtime watch failures restart instead of silently losing
topology, late recreate recovers through bounded polling with
native retry); daemon secrets stripped from provider/plugin/
script child environments; MCP `run_script` stdin/output/timeout
bounds; timeline-identity and `js_len` copies converged; long
env passwords verify and SECURITY.md matches the Rust daemon.
Expected after this batch merges: **680 passed, 0 failed,
2 ignored**.

Still deferred: macOS/Windows native file inventory, git-dir
canary, health metrics, setup-timeout ladder, 250k inventory
cap. Owner decisions pending: upstream `CHANGELOG.md` + zh-CN
keep/delete, Discord link for templates, protocol fmt exclusion
permanence, dead public wrappers in agents-core.

## Hardening batch (WS bounds, subprocess, forge gate, stdio, modes)

Verified at `2fac016` (PR #125): `cargo test --workspace`
**680 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

This batch: daemon WebSocket explicit 100 MiB message/frame
config (settled contract, replacing tungstenite 64/16 MiB
defaults), 10s handshake timeout, connection JoinSet reaping and
shutdown drain, accept-error backoff, and byte-budgeted outbound
queues (64 MiB settled budget; slow consumer closes 1013,
virtual channels close only themselves); shared bounded
subprocess runner (stdin null, capped drained output, timeout
with process-group kill, secret env stripped except the child's
own CLI token) migrated across forge CLIs, workspace git, and
plugin git; forge trust gate enforced at daemon RPC (repo shape,
positive number, explicit host cloud-only, self-hosted via
operator CLI default); bounded stdio line reader (100 MiB JSON-RPC
cap, 64 KiB plugin stderr) across plugin/provider/MCP transports
with kill-on-overflow; home 0700 on creation, `paseo.db` +
sidecars 0600 on every open, record JSON and timeline JSONL
0600; OpenCode HTTP CRLF validation, session-id path encoding,
and response header/body caps checked before allocation.
Expected after this batch merges: **694 passed, 0 failed,
2 ignored**.

Still deferred: explicit self-hosted forge host probe+pin (needs
real `gh`/`glab`/`tea` verification), macOS/Windows native file
inventory, git-dir canary, health metrics, setup-timeout ladder,
250k inventory cap, plugin clone disk cap. Owner decisions
pending: upstream `CHANGELOG.md` + zh-CN keep/delete, Discord
link for templates, protocol fmt exclusion permanence, dead
public wrappers in agents-core.

## Crate rename + metadata/autoArchive/git-limits batch

Verified at `7487bd5` (PR #133): `cargo test --workspace`
**694 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

The owner dropped `-kernel` from crate names: the 27 domain
crates are `agents-<domain>`, with collisions resolved as
`agents-cli-format`, `agents-timeline`, `agents-plugin-contract`,
`agents-provider-model`, and `agents-agent-model`. One mechanical
rename PR; tests identical.

This batch: `agent.metadata.update.request` and
`workspace.metadata.update.request` (replace-whole-object, 64 KiB
cap, feature `metadataUpdate`, labels+metadata exposed on agent
JSON); `autoArchive` on agent create (archive after the first
terminal turn, isolated workspace cascades when unreferenced);
git process limits enforced in the shared bounded runner
(rate/concurrency, high/normal/background lanes, env over
persisted `daemon.git`); docs post-rename truth (domain list,
dead timeline paths, unimplemented config fields marked).
Expected after this batch merges: **696 passed, 0 failed,
2 ignored**.

Still deferred: explicit self-hosted forge host probe+pin,
macOS/Windows native file inventory, git-dir canary, health
metrics, setup-timeout ladder, 250k inventory cap, plugin clone
disk cap, workspace/agent idempotency receipts, timeline
freshness check, provider-switch executor. Owner decisions
pending: upstream `CHANGELOG.md` + zh-CN keep/delete, Discord
link for templates, protocol fmt exclusion permanence, dead
public wrappers in agents-core.

## Security hardening batch (untrusted workspace / transport)

Verified at `84fe2ea`: `cargo test --workspace --offline`
**696 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

This batch: every `git` invocation through the shared bounded
runner neutralizes repo-configured `core.fsmonitor`,
`core.hooksPath`, `core.pager`, and `protocol.ext` via `-c`
overrides, so reading status of an untrusted clone is not code
execution; direct host links refuse to send a credential over
plaintext `ws://` to a non-loopback host (no TLS client compiled
in yet — `wss://` still fails at connect, ssh targets are the
remote path); the SSH transport child no longer inherits daemon
secrets; provider children drain stderr (no pipe deadlock), run
in their own process group with `kill_on_drop`, and one-shot
interrupt actually kills the group and reports `TurnCanceled`;
the daemon caps simultaneous connections at 256, pings admitted
sessions every 30s, and closes peers idle for 90s; host-link
uses the settled 100 MiB WebSocket config with bounded outbound
queue, pending-call cap, and writer deadline; CLI `stop`
validates the agent id, pid, and (on Linux) worker identity
before signalling; plugin stdin writes have a deadline; GitHub
list `state` is allowlisted before argv; small state/manifest
files are read with hard caps; the detached worker prompt
travels on stdin, not argv; Claude/Codex prompts likewise ride
stdin (OpenCode `run` still positional); inherited `GIT_*`
environment is stripped for git/forge children and command-
scope config neutralization propagates via `GIT_CONFIG_*` env
to git grandchildren of forge checkout.
Expected after this batch merges: **708 passed, 0 failed,
2 ignored**.

Still deferred: TLS client for `wss://` (dependency + CA/self-
signed decision), explicit self-hosted forge host probe+pin,
macOS/Windows native file inventory, git-dir canary, health
metrics, setup-timeout ladder, 250k inventory cap, plugin clone
disk cap, workspace/agent idempotency receipts, timeline
freshness check, provider-switch executor, OpenCode prompt
transport, wildcard git filter/textconv/merge-driver residual
in untrusted repos.
Owner decisions pending: upstream `CHANGELOG.md` + zh-CN
keep/delete, Discord link for templates, protocol fmt
exclusion permanence, dead public wrappers in agents-core,
plugin registry protocol/hosting, relay/hub hosting,
GitLab/Gitea polling shape, contributed-provider lifecycle.

## Converge batch (timeline purity, dead code, host tables)

Verified at `f0a6f9b`: `cargo test --workspace --offline`
**708 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

This batch: stale slice/TS-era comments and docs corrected
(host registry/link/multiplexing landed, hub doc row, full CLI
surface, agents-store workspace fields); the SQLite backends
(`queue_store`, `timeline_backend`) moved from `agents-timeline`
into `agents-store` (bundled rusqlite follows), so
`agents-timeline` is pure and `agents-core
--no-default-features` no longer pulls SQLite transitively
through `agents-activity` (verified with `cargo tree`, contract
tests unchanged via the protocol shim re-exporting from
`agents-store`); seven dead napi-seam helpers with zero callers
deleted (recorded in `CLEANUP.md`); strict base64url decode
converged into `agents-text` (pagination cursor and
connection-offer copies deleted, alphabet strictness pinned per
caller); forge manifest vs trust-gate host sets unified into one
table in `agents-core::forge` with the divergence pinned by
tests (the contract remote-parsing table in `agents-forge`
stays separate on purpose); explicit forge `host` in RPCs now
fails closed until per-CLI pinning is wired and proven, instead
of validating then ignoring it.
Expected after this batch merges: **709 passed, 0 failed,
2 ignored** (one new strict-base64url test; no test deleted or
weakened — forge host assertions tightened to the fail-closed
behavior).

Still deferred: TLS client for `wss://` (dependency + CA/self-
signed decision), explicit forge host pinning, OpenCode prompt
transport (needs real-CLI proof), wildcard git
filter/textconv/merge-driver residual in untrusted repos,
macOS/Windows native file inventory, provider-switch executor.
Owner decisions pending: upstream `CHANGELOG.md` + zh-CN
keep/delete, Discord link, protocol fmt exclusion permanence,
dead public wrappers in agents-core, plugin registry
protocol/hosting, relay/hub hosting, GitLab/Gitea polling
shape, contributed-provider lifecycle, authenticated provider
proof (issue #1).

## Host-pin/TLS batch (forge pinning, wss client, read caps)

Verified at `f1993cb`: `cargo test --workspace --offline`
**709 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open.

This batch: remaining unbounded state reads capped (daemon
`config.json` both loaders, projects/workspaces registries,
schedule files, skills transaction manifest, managed-files
manifest, local-credential and worker pid files at 4 KiB);
skill file hash/compare/copy streamed in 64 KiB chunks instead
of slurping whole assets; explicit forge `host` accepted for
GitHub cloud only, with `gh` argv pinning wired (host-qualified
`--repo HOST/owner/repo`, `repo view HOST/owner/repo`,
`api --hostname`) and threaded through every
`forge.github.*` RPC — glab/tea explicit hosts still fail
closed until their pinning is wired and proven; `wss://`
host-link targets connect over rustls with WebPKI roots (no
self-signed/private-CA acceptance: the hello credential is sent
before any identity pin check, so accept-any would leak it);
provider API keys stripped from non-provider children
(workspace scripts, git/forge CLIs) while provider spawns keep
their own auth; OpenCode `serve` startup polls child liveness
and fails fast if the child died (port-squatter TOCTOU), with
per-spawn server password + real-CLI proof still required
before registering that client; timeline JSONL load streamed
line-by-line with a per-line cap.
Expected after this batch merges: **711 passed, 0 failed,
2 ignored** (new gh-pin and wss tests; no test deleted or
weakened — forge host assertions updated for the pinned
github.com acceptance).

Still deferred: glab/tea explicit-host pinning and self-hosted
probe+pin, private-CA/self-signed wss (owner decision),
OpenCode prompt transport + serve password (needs real-CLI
proof), wildcard git filter/textconv/merge-driver residual in
untrusted repos (enumerate-override would break LFS),
timeline retention and agent/workspace count caps (policy
values unsettled), macOS/Windows native file inventory,
provider-switch executor.
Owner decisions pending: upstream `CHANGELOG.md` + zh-CN
keep/delete, Discord link, protocol fmt exclusion permanence,
dead public wrappers in agents-core, plugin registry
protocol/hosting, relay/hub hosting, GitLab/Gitea polling
shape, contributed-provider lifecycle, authenticated provider
proof (issue #1).

## Final-audit batch (clippy zero, docs truth, CI robustness)

Verified at `8ed2de6`: `cargo test --workspace --offline`
**711 passed, 0 failed, 2 ignored**, measured directly; remote
only `main`, 36 crates, no `target/` on disk. Issues #1, #3, #4
remain open. A final audit (clippy triage, dead code/deps,
docs/release readiness) found zero unused dependencies across
the 36 crates and no safe private dead-code deletion beyond one
helper; zero-caller public items are the ported inventory/seams
and stay an owner decision.

This batch: clippy advisory warnings burned down to zero
(`cargo clippy --workspace --all-targets -- -D warnings` exit 0
locally at the pinned 1.100.1 toolchain, including two
deny-by-default `absurd_extreme_comparisons` errors in
agents-media; deliberate scoped allows carry reasons, contract
test edits are assertion-form only; the CI clippy job stays
advisory until gating is decided); README provider status,
quickstart, and embedded example made truthful (pi/muse
catalog-only, interactive clients library-only pending
authenticated proof, ProviderOverride parsed not instantiated,
source-only build with all three binaries, doctest compiles);
`agents-mcp`/`agents-daemon` gain `--help`/`--version` and
unknown-arg rejection; development/docker docs corrected
(`--json` exceptions, password precedence, loopback-only Docker
publish, `--env-file`); CI pins the 1.100.1 toolchain, adds
least-privilege `permissions: contents: read`, job timeouts, a
`agents-core --no-default-features` (no-SQLite) check, and
Docker concurrency/cleanup; shared ETXTBSY-retrying spawner now
covers plugin and SSH spawns; file-observer tests await a setup
ready signal instead of baseline sleeps. Daemon smoke on test
port 17677 with a scratch home: 0700 home, 0600 credential/db,
SIGTERM clean, credential removed (port 6767 never touched).
Expected after this batch merges: **711 passed, 0 failed,
2 ignored** (no test added, deleted, or weakened; negative
observer windows lengthened).

Still deferred / owner decisions: everything listed above,
plus clippy CI gating now that warnings are zero, and the
release channel (prebuilt binaries/crates.io/image registry;
README states source-only until decided).
