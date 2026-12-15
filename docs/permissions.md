# Daemon permissions

The daemon authorizes principals with semantic permissions. RPC names and protocol namespaces are not authority.

## Model

```text
principal -> grants
    |
    +-- authenticated by a device or service credential
    `-- opens a session with equal or narrower authority
```

A principal is the durable identity the daemon authorizes. A credential proves that a device or service represents it. Keep them separate so you can rotate credentials, attach more than one device, and revoke a Hub user without inventing daemon user accounts.

A pairing invitation is neither. It is an expiring, single-use exchange that creates a principal and credential with the permissions selected by its issuer.

## Permissions

| Permission          | Authority                                                                  |
| ------------------- | -------------------------------------------------------------------------- |
| `daemon.read`       | Daemon status, diagnostics, configuration, and provider information        |
| `daemon.manage`     | Restart, update, configuration changes, providers, skills, and plugins     |
| `tunnel.manage`     | Relay, Hub, service tunnel, and public endpoint relationships              |
| `access.manage`     | Pairing invitations, principals, credentials, grants, and revocation       |
| `workspace.read`    | Projects, workspaces, agents, timelines, files, diffs, and terminal output |
| `workspace.write`   | Prompts, agent control, files, terminals, git operations, and scripts      |
| `workspace.manage`  | Create, rename, archive, and remove projects and workspaces; pin workspaces and manage the shared label catalog/assignments |
| `automation.manage` | Schedules, heartbeats, and loops                                           |
| `hub.execute`       | Agent lifecycle, workspace titling, observation, and recovery              |

Agents and terminals use workspace authority. Both can execute code and mutate the workspace, so separate write permissions would claim an isolation boundary the daemon cannot enforce.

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

Connected-host management uses `tunnel.manage`; source-owned connection and metadata replacement
requires the producer or `access.manage`. Routed operations retain both caller and link authority,
see [Connected hosts](connected-hosts.md#ownership-and-authority).

Daemon configuration follows the table directly: `daemon.config.get` needs `daemon.read` and
returns the stored config with the auth password and provider `env` values redacted;
`daemon.config.update` needs `daemon.manage` and applies a sparse patch through the config
store. The password itself is never patchable through config — `daemon.auth.password.set`
keeps its `daemon.manage` + `access.manage` gate. Config RPCs are not forwarded over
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

Permissions are additive allows. Missing authority denies the operation. Do not add deny precedence.

## Resources

Permissions are daemon-wide today. Future grants may select workspaces or agents, but operation classification remains inside the authorization module:

```ts
type Grant = {
  permission: Permission;
  resource: { kind: "daemon" } | { kind: "workspace"; ids: string[] };
};
```

A delegating principal can grant only authority it already possesses. A session may attenuate its principal's grants but cannot widen them.

Workspace-scoped grants require every resource-bearing operation and outbound observation to enforce the same workspace boundary before workspace-specific access ships. There is no file-preview (or general file) RPC in this daemon today — no RPC reads or writes arbitrary paths on a client's behalf (see [SECURITY.md](../SECURITY.md#local-daemon-trust-boundary)) — so any future file surface must gain that resource enforcement as part of landing, not after.

## Principal kinds

A principal is typed `device` or `service`, fixed when its pairing invitation is issued (`daemon.auth.pairing.create` with `principalKind`, or `agents daemon pair --kind service`; feature `daemonServicePrincipals`). Stores written before kinds existed load as `device`. Either kind may carry an opaque `externalSubject` (1-256 bytes, no control characters) naming the external identity it acts for; the daemon stores and echoes it in principal views but never interprets it, enforces no uniqueness, and offers no lookup by subject.

Pairing labels are capped at 256 bytes (no control characters) before anything is persisted; live invitations are capped, and used/expired invitations are pruned after a 24-hour retention window (inside it, a repeat redeem still answers `invitation_used`/`invitation_expired`).

A service session cannot manage its own access, even with `access.manage`: it cannot revoke its own principal or credential, and it cannot mint another service principal, grant `access.manage` to a device principal it could self-redeem, revoke any service principal/credential, or set the daemon password (that would let it replace itself). It may create and revoke linked device principals with lesser grants when granted `access.manage`. Only a normal device or owner session mints or revokes a service principal. The guard follows the principal kind onto virtual channels, so a routed session cannot bypass it.

## Hub

The Hub authenticates as a service principal. Its locally selected grants decide whether it may execute agents, manage the daemon, manage tunnels, or manage access.

Hub user and role identifiers remain opaque external subjects. The Hub may create and revoke linked daemon principals when granted `access.manage`; the daemon does not interpret accounts, organizations, or roles.

Hub enrollment and permission updates exchange these semantic permissions directly. Legacy persisted Hub relationships that contain `hub.execution.*` migrate once to `hub.execute` when the daemon loads them; new relationships never persist or emit transport scopes as authority.
