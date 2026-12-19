# Worktree git

A worktree manager backed by `git worktree`: create, remove,
and restore linked worktrees under a managed root. Workspace
creation can route through it (`workspace.create.request` with
`kind: "worktree"` and `worktreeManagerPluginId`), and
operators can drive it directly with `agents plugin worktree`.

Create follows the kernel create-input shape
`{cwd, action, worktreeSlug?, refName?}`:

- `action: "branch-off"` — new branch `worktreeSlug` from
  `refName` (default `HEAD`), checked out in the worktree.
- `action: "checkout"` — existing branch `refName` checked
  out; `worktreeSlug` optionally names the directory.
- `action: "checkout-pr"` — not supported by this example;
  explicit error.

Remove/restore take `{worktreeRoot, cwd?, force?}` /
`{worktreeRoot, cwd, refName}`. The settled result carries
`worktreeRoot` (and `cwd`, same path) for workspace creation;
the host stamps `pluginId`.

Protocol: [docs/plugins.md](../../docs/plugins.md). Python
standard library only; requires `git` on `PATH`.

## Config

```json
{
  "version": 1,
  "pluginsEnabled": true,
  "plugins": {
    "worktree-git": {
      "source": "directory",
      "path": "/absolute/path/to/plugin-examples/worktree-git",
      "enabled": true,
      "permissions": ["workspace.write", "daemon.read"],
      "settings": { "root": "/home/you/worktrees" }
    }
  }
}
```

With the daemon running, run `agents plugin reload <id>` after
editing config (or restart the daemon); reload needs the daemon,
so without one the edited config applies on the next daemon start. The settings seed
applies on first start only; afterwards use
`agents plugin settings set worktree-git '{…}'`.

## Settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `root` | string (absolute) | unset | Managed root. Worktrees go to `<root>/<repo-name>/<slug>`. When unset, `<repo-parent>/.agents-core-worktrees/<repo-name>/<slug>`. |

Unknown settings keys fail closed (`-32602`, naming the key and the known set) instead of being ignored, so a typo cannot silently fall back to a default.

Branch names with `/` become `-` in the directory name
(`feat/login` → `feat-login`); the branch itself is unchanged.

## Try it

```bash
agents plugin worktree create worktree-git \
  '{"cwd":"/home/you/projects/my-repo","action":"branch-off","worktreeSlug":"feat/login"}'
```

Expected output shape:

```json
{
  "worktreeRoot": "/home/you/worktrees/my-repo/feat-login",
  "cwd": "/home/you/worktrees/my-repo/feat-login",
  "branch": "feat/login",
  "action": "branch-off",
  "repoRoot": "/home/you/projects/my-repo",
  "existed": false,
  "pluginId": "worktree-git"
}
```

```bash
agents plugin worktree remove worktree-git \
  '{"cwd":"/home/you/projects/my-repo","worktreeRoot":"/home/you/worktrees/my-repo/feat-login"}'
# {"worktreeRoot": "…", "removed": true, "pluginId": "worktree-git"}

agents plugin worktree restore worktree-git \
  '{"cwd":"/home/you/projects/my-repo","worktreeRoot":"/home/you/worktrees/my-repo/feat-login","refName":"feat/login"}'
# re-adds the worktree for the existing branch; existed: true if already there
```

## Limits

- Create/remove/restore each answer inside the host's 540s
  worktree-manager timeout (not the 30s tool/hook timeout);
  a git operation still running then fails that request.
- No PR checkout, no submodule/LFS handling beyond what
  `git worktree add` does, no branch deletion on remove (the
  branch stays; delete it yourself).
- Remove without `force` fails on a dirty worktree — by
  design. `force: true` passes `git worktree remove --force`
  and discards uncommitted changes.
- Restore needs the branch to still exist.

## Troubleshooting

- `worktree path already exists`: remove or restore it
  instead of creating again.
- `git worktree add failed: … already checked out`: the
  branch is checked out in another worktree; git allows a
  branch in one worktree at a time.
- `worktreeRoot … is not under settings.root`: remove/restore
  only touch paths this manager created. Worktrees created
  before `root` was set live under `.agents-core-worktrees`;
  either unset `root` or move them.
- `refusing to remove the main worktree`: the path is the
  repository's main checkout, not a linked worktree.

## Security

Remove/restore are confined to the managed root (symlinks
resolved), the main worktree is refused, and dirty worktrees
are not force-removed unless the request says so. Branch names
are validated with `git check-ref-format` and every git call
is argv, never a shell. The daemon RPCs are `daemon.manage`
plus the manager's `workspace.write`; workspace creation
through a manager additionally requires `daemon.manage`.
