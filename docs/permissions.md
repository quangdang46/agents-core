# Daemon permissions

The daemon authorizes principals with semantic permissions. RPC names and protocol namespaces are not authority.

## Model

```text
principal -> grants
    |
    +-- authenticated by a device or service credential
    `-- opens a session with equal or narrower authority
```

A principal is the durable identity the daemon authorizes. A credential proves that a device or service represents it. Keep them separate so you can rotate credentials, attach more than one device, and revoke one credential without inventing daemon user accounts.

A pairing invitation is neither. It is an expiring, single-use exchange that creates a principal and credential with the permissions selected by its issuer.

## Permissions

| Permission          | Authority in this daemon today                                             |
| ------------------- | -------------------------------------------------------------------------- |
| `daemon.read`       | `ping`, `server.info`, redacted `daemon.config.get`, `provider.list`, skills status, `host.list`, plugin list/logs, and the read-side plugin contribution checks (usage/tunnel status/provider status+catalog, each plus the contribution's own permissions) |
| `daemon.manage`     | `daemon.config.update`, skills selection/reconcile/uninstall/import, plugin management and mutating plugin contribution calls (each contribution plus its own permissions; per-RPC gates in [rpc-index.md](rpc-index.md), CLI routing in [cli.md](cli.md)), forge pull/merge-request checkout and merge, and — together with `access.manage` — setting the daemon password |
| `tunnel.manage`     | Connected-host registrations: `host.add/update/remove/probe/call` (but not `host.list`, which is `daemon.read`) |
| `access.manage`     | Pairing invitations, principal listing/revocation, and credential revocation (self-revoke excepted, below) |
| `workspace.read`    | Agent/workspace listing, agent logs and queue listing, timeline subscriptions, workspace git status, label listing, workspace recovery inspection, schedule listing (as one alternative), and forge pull/merge-request reads, facts, and polling |
| `workspace.write`   | Agent create/prompt/control/queue mutation/rewind/fork/delete, agent metadata update, `workspace.create` (see the owner note below), `workspace.script.run`, and forge issue create/close |
| `workspace.manage`  | Workspace archive/unarchive/recovery restore, title, pin, metadata, and the shared label catalog/assignments |
| `automation.manage` | Schedule create/update/pause/resume/delete, and schedule listing (as one alternative) |
| `hub.execute`       | An alternative grant for ordinary agent/workspace/schedule operations (create/prompt/control, workspace create/archive/title/recovery, schedule list/mutation). It is not a Hub relationship: no Hub enrollment or wire connection exists in this core today (see [hub.md](hub.md)) |

The table is the whole surface: [rpc-index.md](rpc-index.md) lists every
method and its gate. There is no daemon restart or update RPC, no file
RPC, and no terminal RPC in this daemon, so no permission grants those;
relay and Hub relationships are likewise not ported, and neither
`tunnel.manage` nor `hub.execute` creates one. Forge gates split by
effect: reads/facts/poll are `workspace.read`, issue create/close are
`workspace.write`, and checkout/merge are `daemon.manage` (they mutate
a checkout / land code through the operator's forge CLI). Plugin gates
split the same way: list/logs and read-side contribution checks are
`daemon.read`; tool calls, settings, restart/reload/stop, and
mutating contribution calls are `daemon.manage` — in every contribution case
the caller and the plugin grant must also both hold the contribution's
declared `requiredPermissions` (see [plugins.md](plugins.md)).

Agents use workspace authority. An agent can execute code and mutate
the workspace through its provider, so separate write permissions
would claim an isolation boundary the daemon cannot enforce.

`workspace.script.run.request` is gated `workspace.write` only,
with no `hub.execute` alternative: it executes a named
`package.json` script from the workspace manifest (`sh -c`,
120s bound, capped output; gate on
`server_info.features.workspaceScriptRun`), which is arbitrary
code execution in the workspace directory, the same reason
`agent.delete` takes no hub alternative. Host-link forwarding
needs `workspace.write` in caller and link alike.

`workspace.create.request` is gated `workspace.write|hub.execute`
(plus `daemon.manage` when `worktreeManagerPluginId` is set), not
`workspace.manage`. That split is an owner decision still to confirm;
this doc records the current gate and does not change it.

Schedules are automation, not workspace writes: `schedule.list` needs
`workspace.read|automation.manage|hub.execute`, and
`schedule.create/update/pause/resume/delete` need
`automation.manage|hub.execute`. `workspace.write` alone neither lists
nor mutates schedules — a principal that managed schedules under the
old write gate must be granted `automation.manage` (the operator
preset already includes it; the viewer preset's `workspace.read`
still lists). `hub.execute` stays an alternative for mutations
because it already authorizes creating and running agents
immediately; a schedule is the same execution deferred, so the
alternative grants no execution authority the Hub session did not
already hold, while `automation.manage` remains the dedicated grant.
Schedule responses never carry MCP secrets: target `mcpServers`
`env`/`headers` values are redacted to `[redacted]` on the wire
(keys visible), so a `workspace.read` list cannot leak them
for non-Hub automation managers. Host-link forwarding is narrower:
routed `schedule.*` calls require `automation.manage` in both the
caller session and the link principal (see
[Connected hosts](connected-hosts.md)).

Connected-host management uses `tunnel.manage`, except `host.list`,
which needs only `daemon.read`. Producer ownership is narrower than
that gate today, and the gap is known: `host.add` registers under the
caller's producer identity, so one producer cannot replace another
producer's source key through `host.add` — but `host.update`,
`host.remove`, `host.probe`, and `host.call` check only
`tunnel.manage` and act on any registration, whoever produced it.
There is no producer-or-`access.manage` check on those paths. Whether
`tunnel.manage` should manage every registration or only its own
producer's is an owner decision still to confirm; until then, grant
`tunnel.manage` as authority over all registrations on the daemon.
Routed operations retain both caller and link authority, see
[Connected hosts](connected-hosts.md#ownership-and-authority).

Daemon configuration follows the table directly: `daemon.config.get` needs `daemon.read` and
returns the stored config with secret values redacted (auth password, provider
`env`/`options`, MCP `env`/`headers`, plugin settings, and any other
secret-named field; keys and shape stay visible);
`daemon.config.update` needs `daemon.manage` and applies a sparse patch through the config
store. The password itself is never patchable through config — `daemon.auth.password.set`
keeps its `daemon.manage` + `access.manage` gate. A legacy bcrypt hash at
`daemon.auth.password` in `config.json` migrates into `daemon-auth.json`
once and is scrubbed from config under the config flock; the auth store
records a tombstone (`legacyPasswordRetired`) in the same write, so a
legacy hash that later reappears in `config.json` is scrubbed and never
honoured again. Rotating or clearing the password outside the daemon
(CLI writing the auth store directly) evicts live password-admitted
sessions on the next revalidation tick, the same as an internal
`daemon.auth.password.set`; local-credential and paired-credential
sessions stay, and an env-managed password's sessions are unaffected
by store rewrites. Credential hello and pairing redeem run off the async
workers under concurrency semaphores (credential: 8, pairing: the attempt
limiter), closing `1013` when saturated. Config RPCs are not forwarded over
connected-host links. See [data-model.md](data-model.md) §2.

Owner, operator, and viewer are UI presets expanded into explicit permissions. Do not persist them as roles. Adding a permission must not silently widen an existing principal.

Presets: `owner` is every permission in the table; `operator` is
`daemon.read`, `workspace.read`, `workspace.write`, `workspace.manage`,
and `automation.manage`; `viewer` is `daemon.read` and
`workspace.read`.

## Pairing grants and defaults

The two ways to issue a pairing invitation default differently, on
purpose:

- **RPC** `daemon.auth.pairing.create.request` (needs `access.manage`):
  omit both `preset` and `permissions` and the grant is the **viewer**
  preset. `preset` and `permissions` are mutually exclusive — sending
  both is `invalid_request`, never a silent winner. An explicitly
  empty `permissions: []` is rejected (`invalid_permission`): omission
  is how a caller asks for the default, and an empty list is treated
  as a client bug rather than a request for a do-nothing principal.
  Field types are strict: a present-but-wrong-typed `preset`, `label`,
  `ttlSecs`, `principalKind`, or `externalSubject` (including `null`)
  is `invalid_request`, never a silent fall-through to a default.
  `permissions` holds at most 64 entries; more is `invalid_request`,
  checked before any entry is read.
  `ttlSecs` defaults to 600 and must be an integer in 1..=3600.
- **CLI** `agents daemon pair`: with no `--permissions` the grant is
  the **owner** preset — every permission, including `access.manage`
  and `daemon.manage`. Filesystem access to the daemon home is
  already owner-equivalent trust, but whoever redeems the code gets
  that full grant, so the CLI warns on stderr and the help text says
  so. Narrow it with `--permissions viewer`, `--permissions operator`,
  or a comma-separated list unless full control is intended. This
  includes the Docker path (`docker exec ... agents daemon pair`);
  see [docker.md](docker.md).

Either way the grant must be a subset of the issuer's own permissions
(the CLI issuer is the local owner); a wider request fails with
`permission_denied` naming the permissions the issuer does not hold.
The code itself is single-use and expiring (default 600 seconds);
only its hash is stored.
An RPC-issued invitation is bound to its issuing session's
authority, and redeem rechecks that authority before creating
anything. A credential session's invitation names its principal
and credential: the principal must still exist, be unrevoked,
and hold every granted permission, the credential must still be
live, and revoking either the principal or that credential
expires the live invitations it minted. Owner sessions have no
principal row, so their invitations bind to what they proved
instead: a password session's code carries the password epoch
digest and dies when the password is rotated or cleared
(including an env password changed across a restart), a
local-credential session's code carries the hash of this run's
local credential and dies on restart, and a code minted in the
unsafe auth-disabled mode carries a `none` marker and redeems
only while auth is still disabled. Revocation and rotation cut
off delegated access, not just existing credentials and
sessions. CLI-issued invitations carry no binding (filesystem
trust), and invitations stored before issuer binding are
grandfathered to their expiry.

Permissions are additive allows. Missing authority denies the operation. Do not add deny precedence.

One exception: a device session may revoke its own credential
(`daemon.auth.credential.revoke.request` naming itself) without
`access.manage` — signing yourself out needs no grant. Revoking any
other credential, or any principal, needs `access.manage`, and a
service session cannot self-revoke at all (see Principal kinds).
Revocation takes effect on in-flight work too: an evicted socket
is terminal — a hello pipelined behind its queued close frame
does not re-admit it, the client reconnects on a fresh socket —
and evicting a session (revoke, channel close, disconnect) aborts
its spawned long RPCs (including the flock-bound mutations)
and its mutating inline RPCs (prompt/stop/permission-respond/
queue-withdraw, awaited on the reader, abort-registered the
same way) and bumps its
admission generation, so work dispatched
before eviction cannot complete a mutation after it. Auth-store,
schedule, skills, host-registry, config, workspace-registry, and
agent-record commits additionally recheck the caller's authority
under their flock immediately before writing/removing, since abort
cannot recall a started blocking write and the flock wait itself
is part of the window a revocation can land in: a schedule
create/update/pause/resume/delete queued on its flock, a skills
save-selection/reconcile/uninstall/import-legacy queued on
`skills.lock`, a host add/update/remove queued on the
`hosts.json` flock, a `daemon.config.update` queued on the
config serialize lock or the `config.json` flock, a workspace
title/pin/metadata or label create/update/delete/set queued on
the workspace registry flock, or an agent create/metadata/detach/
attention-acknowledge/delete queued on the per-record flock,
when the session is evicted or attenuated commits nothing.
Agent archive claims at its point of no return instead — after
the operation lock, before cascade/session teardown — and agent
mode/model claim before the provider apply, so an eviction during
the operation-lock wait or catalog fetch tears nothing down and
applies nothing live. The multi-commit workspace mutations
(`workspace.create`, `workspace.archive`, `workspace.unarchive`,
`workspace.recovery.restore`) run as detached gated units: the
epoch is checked before the first commit and rechecked at each
worktree/workspace commit point (project/receipt, plugin or
native worktree, workspace record, agent cascade, worktree
removal/recreation), with the gate claimed at the first commit
point. Eviction between commit points refuses the remaining
commits and rolls back (worktree/receipt removed, stamped agents
unarchived, a recreated checkout removed) instead of stranding an
orphan worktree or a half-archive/restore. Agent
`agent.timeline.rewind` and `agent.fork` are multi-commit units
of the same shape: the epoch is checked before the interrupt /
operation-lock wait, claimed at the intent/fork journal, and
rechecked before the provider cut/fork, before each fork
timeline-copy chunk, and before retire/publish (handle adopt
and fork publish claim inside the per-record flock). Eviction
between commit points refuses the remaining commits and rolls
back — journal cleared, adopted handle reverted, copied fork
timeline discarded, rewind queue hold reopened — instead of
retiring rows, adopting a cut handle, or publishing a fork
under revoked authority; the provider-side cut/fork itself,
once made, is never adopted. Forwarded and plugin-contribution
calls (`host.call`, plugin tool/usage/tunnel/provider/worktree)
capture grants and epoch atomically and recheck the epoch
before the frame is serialized and again immediately before it
is queued/written, since abort only lands at an await point
and the synchronous send segment would otherwise complete
after eviction; a refusal sends nothing and closes no shared
virtual channel. Once a claim lands,
the detached post-commit steps (link invalidate, provider reload,
revoke eviction, archive/delete teardown, mode/model persist,
workspace create/archive/restore completion, rewind
retire/publish and fork publish/rollback completion) still run to
completion, so aborting the handler after the claim cannot
strand them.

## Resources

Permissions are daemon-wide today. Future grants may select workspaces or agents, but operation classification remains inside the authorization module:

```rust
struct Grant {
    permission: Permission,
    resource: Resource,
}

enum Resource {
    Daemon,
    Workspace { ids: Vec<String> },
}
```

A delegating principal can grant only authority it already possesses. A session may attenuate its principal's grants but cannot widen them.

Workspace-scoped grants require every resource-bearing operation and outbound observation to enforce the same workspace boundary before workspace-specific access ships. There is no file-preview (or general file) RPC in this daemon today — no RPC reads or writes arbitrary paths on a client's behalf (see [SECURITY.md](../SECURITY.md#local-daemon-trust-boundary)) — so any future file surface must gain that resource enforcement as part of landing, not after.

## Principal kinds

A principal is typed `device` or `service`, fixed when its pairing invitation is issued (`daemon.auth.pairing.create` with `principalKind`, or `agents daemon pair --kind service`; feature `daemonServicePrincipals`). Stores written before kinds existed load as `device`. Either kind may carry an opaque `externalSubject` (1-256 bytes, no control characters) naming the external identity it acts for; the daemon stores and echoes it in principal views but never interprets it, enforces no uniqueness, and offers no lookup by subject.

Pairing labels are capped at 256 bytes (no control characters) before anything is persisted; live invitations are capped, and used/expired invitations are pruned after a 24-hour retention window (inside it, a repeat redeem still answers `invitation_used`/`invitation_expired`). The auth store itself is capped at 1024 principals and 4096 credentials, revoked rows included (they are retained for audit/revalidation, so revoking does not free space). A redeem that would pass either cap fails with `too_many_principals` without consuming the invitation; the store needs operator cleanup.

A service session cannot manage its own access, even with `access.manage`: it cannot revoke its own principal or credential, and it cannot mint another service principal, grant `access.manage` to a device principal it could self-redeem, revoke any service principal/credential, or set the daemon password (that would let it replace itself). It may create and revoke device principals with lesser grants when granted `access.manage`. Those principals are not linked to the service principal in any stored record — there is no linkage to follow, so any `access.manage` holder can revoke them, and revoking the service principal does not revoke them. Only a normal device or owner session mints or revokes a service principal. The guard follows the principal kind onto virtual channels, so a routed session cannot bypass it, and it fails closed: if the target lookup cannot read the auth store, the revoke is refused rather than treated as a non-service target.

## Hub

No Hub relationship runs in this core today: [hub.md](hub.md) is the
design contract for the follow-up port, not a description of a live
connection. Nothing enrolls, logs in, or dials a Hub, and granting
`hub.execute` does not create a relationship — it only widens which
ordinary agent/workspace/schedule RPCs that session may call (see the
table above).

What does run is the principal shape that contract would authenticate
as: typed service principals with an opaque `externalSubject`, minted
through pairing invitations. A service principal holding
`access.manage` may create and revoke device principals with lesser
grants; as noted above, no stored linkage ties those device
principals to the service principal, and the daemon does not interpret
accounts, organizations, or roles.

Legacy persisted Hub relationships that contain `hub.execution.*`
migrate once to `hub.execute` when the daemon loads them; new
relationships never persist or emit transport scopes as authority.
That migration is for stored records only — it does not imply a Hub
connection exists.
