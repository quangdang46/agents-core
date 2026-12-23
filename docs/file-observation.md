# File observation

> **Status: Linux observer slice landed; full contract not ported.**
> `agents-core::workspace_git` reads one read-only git snapshot,
> shared by the daemon `workspace.git.status.request` RPC
> (`workspace.read`, feature `workspaceGitStatus`, forwardable over
> host links) and the MCP `workspace_status` tool (local and
> `serverId`-routed). `agents-core::file_observer` watches each
> active workspace: Linux inotify over directories only (git
> object/log/hook trees pruned, git-metadata paths filtered through
> the kernel classifier so lock files stay silent), trailing
> debounce, publish `workspace.git.status.update` only when the
> snapshot changed, baseline not published (setup re-reads once the
> watcher is installed, so a change during setup still publishes),
> unsubscribe a bounded barrier on archive/replace/stop (safe after
> root removal): teardown closes the observation's publish gate
> synchronously, then waits at most 10s to join the task, so a
> refresh stuck in hung git cannot hold the archive lane for the
> sum of its subprocess timeouts and an abandoned task still
> cannot publish (the loop and the forgeWeb waiter publish through
> the gate, and the loop rechecks it after each long await). Stop
> begins teardown for every observation first, then joins them in
> parallel under one aggregate 10s deadline, so N hung refreshes
> cannot serialize stop (and the lifecycle lock it holds) for
> 10s × N; an aborted stop leaves the begun observations in its
> pending stash for the resumed stop to re-join;
> dropping without unsubscribe closes the gate, signals shutdown,
> and the loop joins the native watcher itself. Watch failure,
> the watch cap, non-git roots, and non-Linux platforms degrade to
> bounded polling (5s doubling to 60s while unchanged); a poll
> that later sees a git repository retries the native watcher
> instead of polling for the whole subscription. Native setup
> failures back off independently (5s doubling to 60s, reset on
> success), so a changing workspace does not repeat the setup walk
> on every poll. Setup runs on a blocking thread raced against
> shutdown, never in the async loop: the walk streams `read_dir`
> entries and installs each watch as it goes, stopping at the
> first subdirectory over the watch cap instead of collecting a
> directory's subdirectories first, so a flat tree far over the
> cap degrades to polling after scanning only enough entries to
> prove it. Each attempt carries a generation and stop flag
> checked during the walk and again before its reader installs;
> unsubscribe or a newer attempt makes it stale, and a reader
> installed in that race is joined before the unsubscribe
> barrier resolves (or, past the bounded wait, by the abandoned
> task itself once it unwinds). Feature
> `workspaceFileObservation`. Fully git-ignored directory roots
> (`workspace_ignored_roots`, Git owns ignore evaluation via
> `ls-files --directory`, so directories containing tracked files
> are never excluded wholesale) are pruned from the watch set; the
> exclusion set refreshes on every observer wakeup — ignore-file
> edits and new-directory topology both wake the loop — and a
> changed set restarts the native watcher with the new pruning
> (restart failure degrades to polling). Publishing stays
> snapshot-change-only, so events under a newly excluded root
> cannot publish. The git directory and common directory
> (`workspace_git_dirs`, via `git rev-parse --absolute-git-dir
> --git-common-dir`) are watched as their own scoped roots, so
> linked worktrees and submodules — whose HEAD/index/refs live
> outside the working tree — publish on external checkout/stage/
> commit; metadata events classify under their own Worktree/Common
> scope (longest-prefix root wins). Rename topology: a directory
> moved out or deleted releases its subtree watches (inotify
> watches follow the inode and would otherwise eat the watch cap
> and report under the old path); a moved/deleted workspace or
> git root, an event-queue overflow, or a runtime watch failure
> restarts the watcher on the recreated root, degrading to
> bounded polling with native retry when the root is not back
> yet (no parent watch, so a late recreate recovers on poll
> cadence, not immediately).
>
> Setup carries a 30-second deadline: an attempt that has not
> installed its watcher by then is aborted (generation bump,
> stop flag, installed handle joined) and the subscription
> degrades to polling on the recovery ladder — 30 seconds
> doubling per consecutive timeout, capped at one hour; an
> accepted subscription resets the streak, and degraded
> polling keeps its own cadence throughout. Before a watcher
> is trusted, a one-shot canary file inside each git
> directory must round-trip through the subscription's event
> path within two seconds; a canary that does not come back
> treats the watcher as unavailable and degrades to polling
> (the canary file is removed on every path and never
> publishes). Health: each observation exposes aggregate
> `ObservationHealth` counters (`native_active`/`polling`,
> signals, refreshes, publishes, restarts, refresh failures,
> setup timeouts, canary failures; no path lists) via
> `WorkspaceObservation::health()`. Still deferred from this
> contract: macOS/Windows native inventory and the 250k-entry
> inventory cap (the Linux slice caps watches instead). Do not
> claim the full contract ported until those land.

Recursive filesystem observation goes through one observer service in the core. Create one observer service at the owning service boundary, subscribe roots through it, and close it during owner shutdown. Keep platform watchers, directory discovery, exclusion reconciliation, event batching, failure cleanup, diagnostics, and teardown inside the module. A consumer supplies a root and excluded subtrees; it must not branch on the platform or manage child watchers.

On Linux, watch directories only, with ignored-tree pruning and a watcher cap: watching every file and directory exhausts watcher resources on large trees.

Closing an observation must remain safe after its root is renamed or removed. Workspace archive removes owned worktrees while releasing observation references, so teardown cannot assume the watched path still exists.

`unsubscribe()` is an awaited barrier. Once it resolves, no scan, reconciliation, queued event, native handle, or callback may remain. `updateIgnore()` is the equivalent barrier for excluded paths: events queued below a newly excluded root cannot be delivered after it resolves. Treat path disappearance while scanning, attaching, or receiving a watcher error as rename/archive churn. Surface permission and resource errors so WorkspaceGit can enter bounded polling. `subscribe()` accepts an abort signal; aborting it before it resolves stops the startup scan and rejects. WorkspaceGit aborts every subscription that misses its setup deadline, because an abandoned scan otherwise keeps walking the tree. A timed-out directory retries on the recovery ladder (30 seconds doubling to five minutes), and each consecutive timeout keeps doubling the delay up to one hour. Under sustained CPU load the next scan misses the deadline too, and each attempt repeats the full scan. An accepted subscription resets the timeout streak. Degraded polling keeps its own cadence throughout.

Linux topology repair is trailing-debounced and scoped to the renamed path. A file rename needs one classification stat; a new or moved directory scans only its subtree. Full-tree scans are reserved for startup and ignore-set replacement. A subscription reports changes after `subscribe()` resolves, not the files that already existed. macOS FSEvents can still replay writes made moments before the stream started. Consumers read their initial state after `subscribe()` resolves; WorkspaceGit re-reads its checkout once observation setup completes, because its first refresh runs in parallel with setup. The Linux startup scan therefore emits nothing; only a scoped reconciliation of new topology reports files found before their directory's watcher was installed. Startup creates made every cold diff compute and discard a first revision. Benchmark startup cost with pre-populated trees.

Windows and macOS use one native recursive watcher plus an ignored-pruned, directory-indexed inventory. Native events deliver immediately. Named events trigger serialized shallow scans of their parent directories; known directory events also reconcile that subtree. This recovers concrete create and delete paths omitted by coalescing without walking the whole root for each edit. Classification is admission-controlled to 32 concurrent stat calls, so classification cannot starve the daemon's other filesystem work. Startup and exclusion changes use an awaited full inventory barrier. Activity arms a full safety audit 30 seconds after it settles, with a 30-second minimum interval and a five-minute starvation bound; pathless native events also trigger an immediate shallow root scan. Observation fails into polling rather than retaining more than 250,000 file and directory entries per root. A repository that large is also expensive to poll, so degraded polling doubles its gap from 5 seconds to a 60-second ceiling while the workspace snapshot comes back unchanged, and resets to 5 seconds on the first change. Explicit reads still force a refresh; the ceiling only bounds how long an edit made outside agents-core stays undiscovered.

Read aggregate health from the owning observer service. Runtime metrics include active observations, native handles, tracked native files, pending events and immediate reconciliation work, scoped and full reconciliation activity and latency, and failure counts. `nativeTrackedFileCount` and other per-file counters are native-backend diagnostics only — the Linux backend keeps no per-file inventory and reports zero — so a cross-platform assertion belongs on delivered events, not those counters. Delayed safety audits do not count as pending work. Closing the service releases every subscription and clears its diagnostics. Do not add path lists, watcher handles, or platform-specific controls to this interface.

Git owns Git-ignore evaluation. The observer accepts absolute excluded roots and applies updates without replacing the observation or exposing its watcher topology. This keeps tracked files inside otherwise ignored directories observable and keeps Git policy out of the filesystem module.

Workspace Git verifies each repository metadata subscription with a one-shot canary inside the Git directory. If the event does not round-trip through the subscription callback, treat the watcher as unavailable and enter degraded polling. Refresh working-tree Git-ignore exclusions from ignore-file events, newly observed directories, and watcher recovery, never from a healthy-watcher timer. `git ls-files` reports an ignored directory only once it exists, so new directory topology is a trigger in its own right; the refresh is edge-triggered per directory and debounced so a dependency install collapses into a couple of Git runs.

The port needs real-filesystem contract tests for these invariants, plus manual burst, sustained-create, and teardown soak runs before it ships.
