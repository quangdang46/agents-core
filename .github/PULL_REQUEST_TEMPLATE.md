<!--
Please follow this template. The PR template applies whether you opened the PR via the web UI, `gh pr create`, or any other tool.

You MUST read CONTRIBUTING.md before sending a PR. This repo is the headless Rust core only — there is no UI here; UI consumers live in their own repos.
-->

### Linked issue

Refs #

<!-- Use a closing keyword only when this PR fully resolves the issue. Partial slices keep the issue open with Refs. -->

### Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Enhancement
- [ ] Refactor
- [ ] Protocol / contract
- [ ] Plugin
- [ ] Kernel move/split (no behavior change)
- [ ] Docs

### Reasoning

<!-- A short description of the reasoning of this change in your own words. What was wrong, and how do you hope this PR fixes it. If you can't explain this briefly, the PR is probably too big. Ground it in core consumers: library embedders, CLI/daemon/MCP clients, plugin authors, connected-host operators. -->

### Goals

<!-- A bullet list of what this PR wants to accomplish, include requirements and acceptance criteria. This helps lock down the scope of the PR and prevent expanding scope over the intended goal. -->

### Non-goals

<!-- A bullet list of what this PR does not want to accomplish. Add any intentional trade offs taken. This helps lock down the scope of the PR and prevent expanding scope over the intended goal. -->

### Surfaces touched

<!-- Library (agents-core) / CLI (agents) / Daemon (WebSocket) / MCP (agents-mcp) / Plugin process / Connected host (host-link). Note the OS you tested on. -->

### QA

<!--
This is the section I read most carefully. I need to see that *you* tested this, not that the diff looks plausible.

- Exact commands you ran and their raw output.
- For behavior changes: the actual steps you ran, and what you observed.
- For bug fixes: how you reproduced the bug before, and confirmed it's fixed after.
- For protocol changes: why an old client still parses a new daemon and a new daemon still parses an old client.
-->

### Checklist

- [ ] One focused change
- [ ] `cargo test --workspace --locked` passes
- [ ] `cargo fmt` scoped to the crates touched (never `--all`)
- [ ] Clippy status reported honestly (advisory in CI)
- [ ] Contract-test assertions unchanged for moves/splits; any deleted or modified test justified in the PR body
- [ ] No `target/` or build output committed
- [ ] Docs updated where behavior changed
- [ ] QA evidence above
