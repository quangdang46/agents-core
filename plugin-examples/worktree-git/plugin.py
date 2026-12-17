#!/usr/bin/env python3
"""Worktree git: a worktree manager backed by `git worktree`.

Protocol: docs/plugins.md. Python standard library only.
Create follows the kernel create-input shape
{cwd, action, worktreeSlug?, refName?}: action "branch-off"
creates branch worktreeSlug from refName (default HEAD), action
"checkout" checks out existing branch refName. Remove/restore
take {worktreeRoot, cwd?} where cwd is the main repository.
"""
import json
import os
import subprocess
import sys
import threading
import traceback


class PluginError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


# Settings keys this example reads. An unknown key is almost
# always a typo (allowedRoot for allowedRoots) that would
# otherwise silently fall back to the default -- or, for an
# allowlist, to no restriction at all -- so it fails closed
# on use, like a wrong-typed value. Fix it with
# `agents plugin settings set worktree-git '{...}'`; the next
# call re-reads settings, no restart needed.
KNOWN_SETTINGS = frozenset({"root"})


def check_settings(settings):
    if not isinstance(settings, dict):
        raise PluginError(-32602, "settings must be an object")
    unknown = sorted(set(settings) - KNOWN_SETTINGS)
    if unknown:
        raise PluginError(
            -32602,
            "unknown settings key(s): " + ", ".join(unknown)
            + " (known: " + ", ".join(sorted(KNOWN_SETTINGS)) + ")")
    return settings


class Plugin:
    """Reader thread + pending host-call correlation.

    See ../reference-python/plugin.py for the annotated version.
    """

    def __init__(self):
        self._write_lock = threading.Lock()
        self._pending = {}
        self._pending_lock = threading.Lock()
        self._next_id = 100000
        self._id_lock = threading.Lock()
        self._shutdown = threading.Event()
        self.settings = {}
        self.permissions = []
        self.plugin_id = None

    def send(self, obj):
        with self._write_lock:
            sys.stdout.write(json.dumps(obj) + "\n")
            sys.stdout.flush()

    def log(self, message):
        print(f"[{self.plugin_id or 'plugin'}] {message}",
              file=sys.stderr, flush=True)

    def host_call(self, method, params=None, timeout=10.0):
        with self._id_lock:
            self._next_id += 1
            request_id = self._next_id
        event = threading.Event()
        holder = {}
        with self._pending_lock:
            self._pending[request_id] = (event, holder)
        self.send({"jsonrpc": "2.0", "id": request_id,
                   "method": method, "params": params or {}})
        if not event.wait(timeout):
            with self._pending_lock:
                self._pending.pop(request_id, None)
            raise PluginError(-32000, f"host call {method} timed out")
        if "error" in holder:
            error = holder["error"] or {}
            raise PluginError(error.get("code", -32000),
                              error.get("message", "host error"))
        return holder.get("result")

    def run(self):
        threading.Thread(target=self._read_loop, daemon=True).start()
        self._shutdown.wait()

    def _read_loop(self):
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            if not isinstance(msg, dict):
                continue
            if "method" in msg:
                if msg["method"] == "shutdown":
                    self._shutdown.set()
                    return
                threading.Thread(target=self._dispatch, args=(msg,),
                                 daemon=True).start()
            elif "id" in msg:
                with self._pending_lock:
                    pending = self._pending.pop(msg["id"], None)
                if pending is not None:
                    event, holder = pending
                    if "error" in msg:
                        holder["error"] = msg["error"]
                    else:
                        holder["result"] = msg.get("result")
                    event.set()
        self._shutdown.set()

    def _dispatch(self, msg):
        try:
            result = self.handle(msg.get("method"),
                                 msg.get("params") or {})
        except PluginError as e:
            if "id" in msg:
                self.send({"jsonrpc": "2.0", "id": msg["id"], "error": {
                    "code": e.code, "message": e.message}})
            return
        except Exception:
            self.log(traceback.format_exc())
            if "id" in msg:
                self.send({"jsonrpc": "2.0", "id": msg["id"], "error": {
                    "code": -32000, "message": "plugin error"}})
            return
        if "id" in msg:
            self.send({"jsonrpc": "2.0", "id": msg["id"],
                       "result": result})

    def refresh_settings(self):
        try:
            result = self.host_call("host.settings.get", {})
        except PluginError as e:
            self.log(f"settings refresh failed: {e.message}")
            return check_settings(self.settings)
        if isinstance(result, dict) and isinstance(
                result.get("settings"), dict):
            self.settings = result["settings"]
        return check_settings(self.settings)


MANAGED_SEGMENT = ".agents-core-worktrees"

def _clean_env():
    # GIT_* in the inherited environment (GIT_DIR, GIT_WORK_TREE,
    # GIT_INDEX_FILE, ...) would redirect every git invocation
    # away from the checked cwd. Strip them; never prompt.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("GIT_")}
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


def run_bounded(argv, cwd, timeout, cap, keep="tail"):
    """Run argv capturing at most `cap` bytes per stream.

    subprocess.run(capture_output=True) buffers unbounded output
    in memory before any cap applies -- a check/git command
    printing gigabytes OOMs the plugin. Reader threads drain
    both pipes keeping only the head or tail; on timeout the
    whole process group is killed. Returns
    (returncode, stdout, stderr, timed_out).
    """
    proc = subprocess.Popen(
        argv, cwd=cwd, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, env=_clean_env(),
        start_new_session=True)
    buffers = {"out": bytearray(), "err": bytearray()}

    def drain(stream, buf):
        try:
            while True:
                chunk = stream.read(65536)
                if not chunk:
                    return
                if keep == "tail":
                    buf += chunk
                    if len(buf) > cap:
                        del buf[:len(buf) - cap]
                elif len(buf) < cap:
                    buf += chunk[:cap - len(buf)]
        except (OSError, ValueError):
            return

    threads = [
        threading.Thread(target=drain, args=(proc.stdout, buffers["out"]),
                         daemon=True),
        threading.Thread(target=drain, args=(proc.stderr, buffers["err"]),
                         daemon=True),
    ]
    for thread in threads:
        thread.start()
    timed_out = False
    try:
        returncode = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, 9)
        except (ProcessLookupError, PermissionError, OSError):
            proc.kill()
        returncode = proc.wait()
    for thread in threads:
        thread.join(timeout=2)
    return (returncode,
            buffers["out"].decode("utf-8", "replace"),
            buffers["err"].decode("utf-8", "replace"),
            timed_out)



class WorktreeGit(Plugin):
    def handle(self, method, params):
        if method == "initialize":
            self.plugin_id = params.get("pluginId")
            self.permissions = params.get("permissions") or []
            self.settings = params.get("settings") or {}
            return {
                "protocolVersion": 1,
                "capabilities": ["worktree"],
                "tools": [],
                "hooks": [],
                "worktreeManager": {
                    "hasRemove": True,
                    "hasRestore": True,
                    "requiredPermissions": ["workspace.write"],
                },
            }
        request = params.get("request") or {}
        if method == "plugin.worktree.create":
            return self.create(request)
        if method == "plugin.worktree.remove":
            return self.remove(request)
        if method == "plugin.worktree.restore":
            return self.restore(request)
        raise PluginError(-32601, f"unknown method {method}")

    # -- git helpers ------------------------------------------------

    def git(self, cwd, argv, check=True):
        try:
            returncode, stdout, stderr, timed_out = run_bounded(
                ["git", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null",
                 "-c", "core.pager=cat", "-c", "protocol.ext.allow=never",
                 "-C", cwd, *argv],
                cwd, 25, 1024 * 1024, keep="head")
        except OSError as e:
            raise PluginError(-32000, f"cannot run git: {e}")
        if timed_out:
            raise PluginError(-32000, "git timed out")
        proc = subprocess.CompletedProcess(
            argv, returncode, stdout=stdout, stderr=stderr)
        if check and proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or "").strip()
            raise PluginError(
                -32000, f"git {' '.join(argv)} failed: {detail[:500]}")
        return proc

    def repo_root(self, cwd):
        if not isinstance(cwd, str) or not cwd.strip():
            raise PluginError(-32602, "request requires 'cwd'")
        real = os.path.realpath(cwd)
        if not os.path.isdir(real):
            raise PluginError(-32602, f"cwd {cwd!r} is not a directory")
        out = self.git(real, ["rev-parse", "--show-toplevel"]).stdout
        return os.path.realpath(out.strip())

    def checked_branch(self, repo, name, field):
        if not isinstance(name, str) or not name.strip() \
                or name.startswith("-"):
            raise PluginError(-32602,
                              f"request requires branch '{field}'")
        proc = self.git(repo, ["check-ref-format", "--branch", name],
                        check=False)
        if proc.returncode != 0:
            raise PluginError(-32602, f"invalid branch name {name!r}")
        return name

    @staticmethod
    def settings_root(settings):
        """Validated settings.root, or None when unset.

        Present but wrong-typed (or relative) fails closed: it
        used to fall back to the default managed segment, so a
        root the operator meant as a restriction silently
        restricted nothing.
        """
        if "root" not in settings:
            return None
        root = settings["root"]
        if not isinstance(root, str) or not root.strip() \
                or not os.path.isabs(root):
            raise PluginError(
                -32602, "settings.root must be an absolute path string")
        return os.path.realpath(root)

    def managed_root(self, repo):
        settings = self.refresh_settings()
        root = self.settings_root(settings)
        repo_name = os.path.basename(repo)
        if root is not None:
            return os.path.join(root, repo_name)
        return os.path.join(os.path.dirname(repo), MANAGED_SEGMENT,
                            repo_name)

    def checked_managed_path(self, path):
        """Remove/restore only touch paths this manager created."""
        if not isinstance(path, str) or not path.strip():
            raise PluginError(-32602,
                              "request requires 'worktreeRoot'")
        real = os.path.realpath(path)
        settings = self.refresh_settings()
        base = self.settings_root(settings)
        if base is not None:
            if real == base or not real.startswith(base + os.sep):
                raise PluginError(
                    -32602,
                    f"worktreeRoot {path!r} is not under "
                    "settings.root")
        elif f"{os.sep}{MANAGED_SEGMENT}{os.sep}" not in real + os.sep:
            raise PluginError(
                -32602,
                f"worktreeRoot {path!r} is not under a "
                f"{MANAGED_SEGMENT} directory; set settings.root "
                "to manage worktrees elsewhere")
        return real

    # -- operations -------------------------------------------------

    def create(self, request):
        repo = self.repo_root(request.get("cwd"))
        action = request.get("action")
        slug = request.get("worktreeSlug")
        ref = request.get("refName")
        if action is None:
            action = "branch-off" if slug else "checkout"
        if action == "checkout-pr":
            raise PluginError(
                -32602, "checkout-pr is not supported by this "
                        "example; use branch-off or checkout")
        if action not in ("branch-off", "checkout"):
            raise PluginError(-32602, f"unknown action {action!r}")
        if action == "branch-off":
            branch = self.checked_branch(repo, slug, "worktreeSlug")
            base = ref if isinstance(ref, str) and ref.strip() \
                else "HEAD"
            if base.startswith("-"):
                raise PluginError(-32602, f"invalid refName {base!r}")
            path_name = branch.replace("/", "-")
            argv_tail = ["-b", branch]
        else:
            branch = self.checked_branch(repo, ref, "refName")
            base = branch
            path_name = (slug if isinstance(slug, str)
                         and slug.strip() else branch).replace("/", "-")
            if path_name in (".", "..") or path_name.startswith("-"):
                raise PluginError(-32602,
                                  f"invalid worktreeSlug {slug!r}")
            argv_tail = []
        root = self.managed_root(repo)
        path = os.path.join(root, path_name)
        if os.path.exists(path):
            raise PluginError(
                -32000, f"worktree path already exists: {path}")
        os.makedirs(root, exist_ok=True)
        self.git(repo, ["worktree", "add", *argv_tail, path, base])
        self.log(f"created {path} branch={branch} action={action}")
        return {
            "worktreeRoot": path,
            "cwd": path,
            "branch": branch,
            "action": action,
            "repoRoot": repo,
            "existed": False,
        }

    def bound_managed_path(self, request, path):
        # Bind the worktree to the requesting repo: a managed
        # path belonging to another repo must not be removable
        # or restorable through this repo's request.
        repo = self.repo_root(request.get("cwd"))
        root = os.path.realpath(self.managed_root(repo))
        if path == root or not path.startswith(root + os.sep):
            raise PluginError(
                -32602,
                f"worktreeRoot {path!r} is not managed for repo "
                f"{repo!r}")
        return repo

    def remove(self, request):
        path = self.checked_managed_path(
            request.get("worktreeRoot") or request.get("cwd"))
        self.bound_managed_path(request, path)
        if not os.path.isdir(path):
            raise PluginError(-32602,
                              f"worktreeRoot {path!r} does not exist")
        # Refuse the main worktree: there git-dir == git-common-dir.
        git_dir = self.git(path, ["rev-parse", "--git-dir"]).stdout
        common = self.git(
            path, ["rev-parse", "--git-common-dir"]).stdout
        if os.path.realpath(os.path.join(path, git_dir.strip())) == \
                os.path.realpath(os.path.join(path, common.strip())):
            raise PluginError(-32602,
                              "refusing to remove the main worktree")
        repo = request.get("cwd")
        run_in = self.repo_root(repo) if isinstance(repo, str) \
            and repo.strip() and os.path.realpath(repo) != path \
            else path
        argv = ["worktree", "remove"]
        if request.get("force") is True:
            argv.append("--force")
        argv.append(path)
        # Without force, git refuses a dirty worktree. That is the
        # point: uncommitted work is never silently discarded.
        self.git(run_in, argv)
        self.log(f"removed {path}")
        return {"worktreeRoot": path, "removed": True}

    def restore(self, request):
        path = self.checked_managed_path(request.get("worktreeRoot"))
        self.bound_managed_path(request, path)
        if os.path.isdir(path):
            return {"worktreeRoot": path, "cwd": path,
                    "existed": True}
        repo = self.repo_root(request.get("cwd"))
        branch = self.checked_branch(repo, request.get("refName"),
                                     "refName")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.git(repo, ["worktree", "add", path, branch])
        self.log(f"restored {path} branch={branch}")
        return {"worktreeRoot": path, "cwd": path, "branch": branch,
                "repoRoot": repo, "existed": False}


if __name__ == "__main__":
    WorktreeGit().run()
