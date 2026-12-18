# Git tools

Read-only git queries as operator tools: `status`, `log`,
`diff-stat`, `branch`. Each takes a `cwd`; `log` also takes
`limit` (1–100) and `ref`, `diff-stat` takes `ref`.

Plugin tools are an operator surface — the daemon RPC
`plugin.tool.call.request` (`daemon.manage` plus the tool's
`workspace.read`) or `agents plugin call`. Agents do not call
plugin tools; this does not give an agent git access it did
not already have.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only; requires `git` on `PATH`.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "git-tools": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/git-tools",
      "enabled": true,
      "permissions": ["workspace.read", "daemon.read"],
      "settings": { "allowedRoots": ["/home/you/projects"] }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The settings seed
applies on first start only; afterwards use
`agents plugin settings set git-tools '{…}'`.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `allowedRoots` | string[] | unset (any cwd) | When set, `cwd` must be under one of these roots. |
| `maxOutputChars` | int | `20000` | Cap on git output returned, clamped to 1000–200000. |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

## Try it

```bash
agents plugin call git-tools status '{"cwd":"/home/you/projects/my-repo"}'
```

Expected output shape:

```json
{
  "cwd": "/home/you/projects/my-repo",
  "branch": "main",
  "clean": false,
  "header": "## main...origin/main",
  "entries": [" M src/lib.rs", "?? notes.txt"]
}
```

```bash
agents plugin call git-tools log '{"cwd":"/home/you/projects/my-repo","limit":3}'
# {"cwd": "…", "commits": ["a1b2c3d 2026-12-14 subject", …]}

agents plugin call git-tools diff-stat '{"cwd":"/home/you/projects/my-repo","ref":"HEAD"}'
# {"cwd": "…", "stat": " src/lib.rs | 4 ++--\n 1 file changed…", "clean": false}
```

## Troubleshooting

- `git … failed: fatal: not a git repository`: `cwd` is not
  inside a worktree.
- `cwd … is not under allowedRoots`: widen the setting or
  call with a directory under it. Symlinks are resolved
  before the check.
- `invalid ref`: refs must match `[A-Za-z0-9][A-Za-z0-9._/-]*`
  with no `..`. Ranges (`a..b`), reflog syntax (`HEAD@{1}`),
  and pathspecs are deliberately not accepted.
- Empty `branch`: detached HEAD. `branch` tool still reports
  the short HEAD hash.

## Security

Every command is a fixed read-only git argv; arguments fill
validated slots only (no shell, refs cannot become flags).
`allowedRoots` is the boundary to set when other operators or
UIs can call these tools — without it, any caller who can call
the tool can read git state of any repository the daemon user
can read. The plugin process itself is not sandboxed.
