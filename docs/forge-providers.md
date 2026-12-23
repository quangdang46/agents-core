# Adding a Git Forge

> **Status:** the forge registry is ported
> (`crates/agents-core/src/forge.rs`: forge-id parsing, host
> normalization, cloud hosts, `ForgeRegistry`). GitHub, GitLab, and
> Gitea clients are ported over their CLIs (`gh`/`glab`/`tea`),
> including GitHub writes, merges, and GitHub/GitLab/Gitea
> checkout execution in a validated cwd (daemon RPCs
> `forge.github.pull_request.checkout` /
> `forge.gitlab.merge_request.checkout` /
> `forge.gitea.pull_request.checkout`, `daemon.manage`).
> Change-request facts landed for all three clients as the open
> `forgeSpecific` envelope (`forge.github.pull_request.facts` with
> normalized checks and trait constants,
> `forge.gitlab.merge_request.facts`,
> `forge.gitea.pull_request.facts`), and GitHub polling is one
> batched GraphQL wave per retained-target set against a shared
> account budget (`forge.github.pull_request.poll`);
> this document is the contract for that work.

The forge layer is a registry/manifest system. A forge is a runtime
concern: shared protocol messages carry neutral/open facts, the core
adapter owns behavior, and UI consumers own presentation.

The maintainer litmus test:

> Adding a new forge means adding a new module that implements an
> interface, plus one entry in the centralized registry/manifest.

## Operations matrix

Every operation exists on both surfaces — daemon `forge.*` RPC and
`agents forge <github|gitlab|gitea> pr|issue ...` CLI — except the
GitHub-only rows, which the CLI refuses for the other forges
(exit `2`) and which have no daemon RPC at all. 21 forge/operation
combinations:

| Operation | GitHub (`gh`) | GitLab (`glab`) | Gitea (`tea`) |
| --- | --- | --- | --- |
| `pr view` | yes | yes | yes |
| `pr facts` | yes | yes | yes |
| `pr merge` | yes | yes | yes |
| `pr checkout` | yes | yes | yes |
| `pr poll` | yes | no — GitHub-only | no — GitHub-only |
| `issue create` | yes | yes | yes |
| `issue close` | yes | no — GitHub-only | no — GitHub-only |

GitHub `pr view` (CLI and `forge.github.pull_request` RPC, one
shared core payload) carries `checks` plus `checksError`:
`null` when the checks read succeeded (including a PR with no
checks), otherwise the failure message as a string with
`checks: []` — an empty list never silently means both. The PR
read itself still errors. GitLab/Gitea `pr view` carry no
checks fields; their checks live in `pr facts`.

Merge methods: `merge|squash|rebase` on GitHub and Gitea; GitLab
accepts `merge|squash` only and `rebase` is refused before any CLI
spawns. `--delete-branch` works on all three (GitLab maps it to
`--remove-source-branch`). `pr checkout --cwd` must name an
existing checkout directory; it is mutated in place, and a
missing/non-directory cwd is an error, never a fallback to the
daemon's directory.

Explicit `--host` / RPC `host`: only `github.com` is accepted and
pinned (`gh` host-qualified `--repo`, `api --hostname`), with the
pinned host normalized (trimmed, lowercased, trailing dots dropped)
in the `gh` argv regardless of pin/cancellation order; every
other explicit host fails closed on all operations and forges,
because `glab`/`tea` pinning is not wired/proven yet. Omit it (or
send `host: null`, as with the other optional forge RPC fields
`state`/`method`/`title`/`body`/`comment`/`deleteBranch`/`squash`,
where `null` means absent) to
use the operator-configured CLI default, including self-hosted
instances the operator already authenticated to. The github.com
token env keys (`GH_TOKEN`/`GITHUB_TOKEN`) ride along only when
the target host is github.com (or the unpinned operator default
with no `GH_HOST` naming another instance): a self-hosted/GHES
probe, lookup, pin, or checkout from a self-hosted origin runs
`gh` secret-stripped, so the cloud token neither satisfies that
host's auth probe nor is routed to it.

Execution bounds: daemon forge RPCs run under two concurrency
caps — 2 in-flight operations per session and 8 daemon-wide
across all sessions; a call past either cap is refused with
`resource_limit` ("too many concurrent forge operations"), not
queued. If the requesting session disconnects or is evicted
mid-operation, the daemon cancels the forge CLI: its process
group is killed and reaped, and the concurrency slot releases
when the CLI exits. Cancellation stops the local CLI only — a
request the CLI already sent to the forge may still land there,
and nothing is rolled back. The CLI runs forge operations in-process with no such cap
(one operation per CLI process). Both gates cap caller text
before it reaches forge CLI argv: `repo` at most 512 bytes,
issue `title` at most 1024 bytes, issue `body` and close
`comment` at most 64 KiB, `host` at most 253 bytes, and
`state`/`method` enum values at most 32 bytes, all with control
characters refused; gate errors name the field and cap and never
echo the repo, text, host, state, or method. An unknown GitLab
merge-request state is refused the same way instead of silently
meaning open. Non-checkout operations run the
forge CLI in a neutral directory (`std::env::temp_dir`), never the
daemon/CLI process cwd — every operation names its repository
explicitly, so the checkout the operator happens to sit in must
not influence it. Checkout alone runs in its validated `--cwd`.

## Registrations

For forge `acme`, the expected end state is:

1. **Manifest entry** — optional, only when the forge should be
   presented by shared manifest data: label, nouns, sign-in CLI, cloud
   hosts.
2. **Core adapter** — a module implementing the forge service trait,
   any adapter-owned fact types/guards/constants beside it, and one
   registry entry in `crates/agents-core/src/forge.rs`.
3. **Client presentation** — icons, brand color, URL grammar, and pane
   contributions belong to UI consumers, registered in their own
   registries. Nothing presentation-shaped enters this repo.

There should be no protocol typed-union arm, no central icon/color/url/
facts map, and no central union of known forge facts.

## Protocol

`forgeSpecific` on change-request status is an open envelope: an object
with a `forge` string tag and arbitrary additional fields.

The `forgeSpecific.forge` field is a **facts-family tag**, not the
workspace brand id. Gitea, Forgejo, and Codeberg can all emit
`forgeSpecific.forge === "gitea"` when they share the same facts shape,
while top-level `status.forge` keeps the brand id (`"gitea"`,
`"forgejo"`, `"codeberg"`).

The protocol does not validate per-forge fact fields. Consumers that
understand a facts family validate at runtime with their own guard.
Unknown or schema-mismatched facts render neutrally instead of failing
the whole message parse. This is the version-skew win: an old client can
receive facts from a newer forge and still show the change request in a
neutral state. See [protocol-compatibility.md](protocol-compatibility.md).

Check results keep a stable normalized `status` for aggregation and an
optional open `traits` list for composable forge-neutral refinements
such as `manual`, `action_required`, and `warning`. Consumers ignore
unknown traits and fall back to `status`; `rawStatus` preserves
provider-native detail. Do not add provider vocabulary to the normalized
status union. Producers and consumers share the trait constants from one
definition — use those instead of string literals so classification and
emission cannot drift apart.

Shipped GitHub compatibility stays separate: `status.github` remains
accepted for released peers, mirrored from the GitHub facts under a
`COMPAT(forgeSpecific)` tag. Do not add a compatibility shim unless a
released peer can actually produce the state.

## Core adapter

Shared core code only promises the open envelope: a `forge` tag plus
arbitrary fields. Adapter-owned modules define the typed fact shapes
and guards. An adapter can keep strong internal types for construction
and command guards, but shared code must not grow a central list of
forge fact arms.

Register the adapter with a service factory, `matches_host` from the
manifest cloud hosts, and a host probe when self-hosted/Enterprise
detection is supported.

Current change-request lookup matches the branch and repository for
both open and terminal requests. Prefer an open request, then a
terminal request at the local HEAD, then the most recently updated
terminal request. When the forge identifies the checkout's branch as the
origin repository's default branch, only open requests are eligible. A
reused feature branch can show its previous request until a new one
opens. Auto-archive separately requires an observed open-to-merged
transition and a fresh exact match between checkout HEAD and the
change-request head, along with the existing workspace safety checks.
Keep checkout HEAD in adapter cache and poll identities so checkout
changes refresh the facts used by archive eligibility.

Cloud hosts in the manifest are a bounded public-host list, not a
self-host allowlist. Self-hosted detection is a trust gate: the core
only talks to a forge host that is either a known cloud host or one the
forge CLI is already authenticated to. Adapter probes must not make
anonymous HTTP requests to remote-derived hosts, and adapters must not
route credentials to an unauthenticated host. An explicit `host`
in a forge RPC is accepted only for GitHub's cloud host
(`github.com`), where `gh` pinning is wired (host-qualified
`--repo HOST/owner/repo`, `api --hostname`); every other explicit
host is refused until per-CLI pinning is wired and proven, since
accepting a host the client then ignores would silently operate
on the wrong instance. Omit `host` for the operator default.

### Web links: `forgeWeb`

The daemon publishes `forgeWeb` on the workspace descriptor and on
checkout status. Clients build every forge URL from it instead of
parsing `origin` themselves.

- `host` is the browsable host: an `ssh -G` alias such as
  `github.com-work` and a cloud SSH host such as `ssh.github.com`
  resolve to the cloud host; self-hosted hosts pass through.
- `referenceRepository` is the repository that owns issue and
  change-request numbers: the parent when `origin` is a fork. `#123`
  links there; `owner/repo#123` keeps the repository you wrote.
- Branch and file links stay on the `origin` repository. A feature
  branch usually exists only on the fork.

An adapter opts into `referenceRepository` with an optional
reference-repository lookup. GitHub reads `parent` from `gh repo view`,
GitLab reads `forked_from_project` from `glab api`, and the Gitea family
reads `parent` from `tea api`. The lookup always names the `origin`
repository explicitly, so it does not depend on the CLI's
default-repository choice, and it rejects on any CLI failure. A
successful answer is cached for as long as the remote stays the same.
The first snapshot publishes `{ host }` immediately and the reference
repository follows in a later update, so a slow or signed-out forge CLI
never holds back checkout state. A failed lookup (signed out, network
down) leaves links on `origin` and is retried by the next refresh once
a minute has passed.

The daemon derives `forgeWeb` from `origin` at read time on the
`workspace.list` descriptor and the `workspace.git.status` snapshot
(including the observer's status-update event); the persisted
workspace record never carries it. The resolved `origin` URL is
cached per workspace cwd keyed by the stat fingerprint of the git
config files git would read (local/common/worktree plus global and
system), in a bounded cache, so repeated list/status reads do not
respawn `git remote get-url origin` per workspace; a config change
(stat-visible, including a same-length edit with a restored mtime)
misses the cache, and configs using `include`/`includeIf`, git
environment overrides, and credential-bearing URLs (userinfo,
query/fragment, scp-like passwords) are never cached. A transient
git failure is never negative-cached either; only a definitive
"no `origin`" (or non-git directory) is.
Non-git workspaces, a missing `origin`, and remotes outside the
recognized transports (local paths,
`file://`, `git://`) publish no `forgeWeb`. SSH aliases resolve
through a bounded `ssh -G`; a self-hosted host passes through, and
its lookup runs only through a forge CLI already authenticated to
exactly that host (the trust gate above) — `gh`/`glab` pinned by
hostname, `tea` by selecting the login whose URL host matches, with
no fallback to a CLI's default instance.

## Checklist

To add `acme`:

1. Add the manifest entry if the shared manifest should know its label,
   nouns, sign-in CLI, or cloud hosts.
2. Add the adapter module implementing the forge service trait.
3. Add adapter-owned fact types beside it if it reports native facts.
4. Add one registry entry.
5. If the forge's CI/data model does not fit an existing required
   service field, widen the shared trait (plus the wire types and their
   guards) instead of faking a value — e.g. Gitea Actions runs carry no
   check-run id, so the check-details options made `checkRunId`
   optional with `workflowRunId` as the alternative address. Widening a
   shared field is not forge-local: verify every consumer rather than
   assuming the change only reaches the new adapter.
6. Run targeted tests: manifest/registry/resolver, the adapter tests,
   and the protocol shapes the adapter emits. Verify against the real
   forge CLI before the adapter joins the default registry.

## Gotchas

- GitHub is a normal registry entry plus released compatibility shims.
  Keep all real shims tagged with `COMPAT(name)`.
- Gitea-family facts use `forgeSpecific.forge === "gitea"` even when the
  top-level brand is Forgejo or Codeberg.
- Gitea checks read the combined commit status of the PR head sha via
  `tea api /repos/{owner}/{repo}/commits/{sha}/status` (tea >= 0.12;
  argv verified against tea 0.16.0, live-instance proof pending an
  authenticated login). `warning` maps to `failure` with the
  `warning` trait per the kernel contract, unlike GitHub. A failed
  read degrades to `checksStatus: "none"` plus `checksError`.
- Gitea's legacy Actions task endpoint cannot filter by commit, may
  enforce a page size below the requested limit, and omits
  rerun-attempt numbers. Walk a bounded number of pages using
  `total_count` and filter locally. Preserve ambiguous same-run tasks:
  display names are not stable job identities, so name-based
  deduplication can hide a real failure.
- A blocked Gitea Actions task is not necessarily manual: only add the
  `action_required` trait when the matching run metadata reports
  `need_approval`.
- Brand icons and colors are client presentation; they cannot come from
  protocol manifest data.
- Source URL grammars are client-side because blob/tree path syntax is
  forge-specific. If a forge has no grammar, clients omit the "Open on
  …" source link rather than constructing a wrong URL.
- Pasted issue/change-request URL recognition is client-side and
  registry driven. Do not add a central forge switch or guess a
  self-hosted Gitea-family brand from URL shape.
- GitLab pipeline status constants belong to the GitLab adapter, not
  the protocol.
- GitLab `manual` jobs need `allow_failure` to distinguish optional
  gray jobs (`manual`) from blocking jobs (`manual` plus
  `action_required`). A failed allowed-failure job carries the
  `warning` trait, and `canceling` remains active until GitLab reports
  a terminal status.
- GitHub change-request polling owns one account-wide GraphQL budget.
  Coordinate retained targets per host, batch their reads, and stop
  until GitHub's reset time when the reserve is exhausted. Never add a
  per-target GitHub request to the poll path. Resolve fork requests
  through their parent repository without abandoning the shared batch.
  One wave is 1..=50 targets (duplicates included) on every surface
  — core `MAX_POLL_TARGETS`, the daemon gate, and CLI
  `forge github pr poll --targets` share the cap; zero targets
  (including a CLI list that is empty after dropping blank entries,
  `--targets ",,,"`) or more than 50 is `invalid_request`
  (CLI `invalid_config`, exit `2`) before any forge CLI spawns,
  never an empty success or a `forge_error`.
- GitLab and Gitea polling is not settled here: no batched read shape or
  account budget is defined for `glab`/`tea`, so there is no
  `forge.gitlab.*.poll` or `forge.gitea.*.poll` RPC. The facts RPCs are
  the current read path. Do not mirror the GitHub poll wave with
  per-target CLI calls; settle the batch shape and budget in this doc
  first.
