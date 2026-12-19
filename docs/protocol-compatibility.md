# Protocol Compatibility

Clients and the daemon are separate products that ship separately. A user
updates a client from an app store or an auto-update; they update the
daemon when they feel like it. Every combination happens in the wild: new
client against an old daemon, old client against a new daemon, and both
sides months apart.

Development can have the same version drift: a client reload picks up new
code while a long-running daemon keeps its loaded version. Check the
connected daemon version when diagnosing behavior that crosses this
boundary.

Two contracts follow from it.

## The protocol contract: always compatible

A wire change must not break parsing in either direction. An old client
still parses messages from a new daemon. A new daemon still parses
messages from an old client.

Wire types live in `crates/agents-daemon/src/protocol.rs`; dispatch lives
in `crates/agents-daemon/src/rpc.rs`. New RPC names follow
[rpc-namespacing.md](rpc-namespacing.md).

How the wire actually works today, because the rules below only make
sense against it: most payloads are `serde_json::Value` built with
`json!` on the way out and read field-by-field (`req_str`, `as_bool`,
and friends) on the way in. There is no typed schema per RPC. Unknown
keys are ignored because nothing rejects them, not because a schema
declares them ignorable — and a handler that reads a field strictly
(wrong type is `invalid_request`) stays strict for that field. The
envelope is the strict part: `type` must be a string, `requestId`
must be a string or null when present, and a frame that fails that
parse is `invalid_json` after admission and a close before it. An
unknown `type` after admission is answered `unknown_rpc`, not dropped.
`hello` ignores unknown keys like every wire object, but a
wrong-typed known hello field rejects the whole hello
(`invalid_hello`, close 4002) instead of discarding the body and
admitting on the upgrade bearer token. Session envelopes unwrap at
most two deep. Known optional fields are strict in the same way:
absent or `null` means not provided, but a present wrong-typed
value is `invalid_request`, never silently read as absent — a
numeric `agentId` must not widen a subscription to all agents, and
a wrong-typed `credential` must not register a credential-less
host. Unknown keys stay ignored.

- New fields are optional on read, with a sensible default. In serde
  terms: `#[serde(default)]` or `Option<T>`, never a bare required field
  added to an existing message. `ServerFeatures` follows this for
  every flag: a missing flag reads `false`, so an old daemon's smaller
  `features` object parses, and a flag an old client does not know is
  ignored.
- Never flip optional to required, remove a field, or narrow a type.
  `String` to an enum and nullable to non-null are both narrowing.
- A field you stop sending stays accepted. You stop writing it, you don't
  stop reading it.
- Wire objects ignore keys they do not know. Never add
  `#[serde(deny_unknown_fields)]` to a type that reads another process's
  data. The deliberate exception is local files that should reject
  typos, and the plugin manifest/declaration surface is strict by
  design on exactly that basis: an unknown `requirements` key, an
  unknown field on an `initialize` declaration object, or an explicit
  `null` where a field should be omitted fails validation instead of
  being ignored (see [plugins.md](plugins.md)). That strictness is
  for operator-authored local input, never for the daemon wire.
- There is no blanket unknown-variant rule. An unrecognized tag or
  enum value inside a list does whatever that handler does with it —
  some readers filter unknown entries out, others reject the request.
  Check the handler before relying on either; do not assume one bad
  element costs only itself. Skipping is not support — when an old
  reader must see something for the feature to make sense, gate the
  new value at serialization.
- Normalization happens in an explicit pass after parsing, not inside
  deserialization. Wire types stay pure structural declarations.

Two questions to ask before you commit a wire change:

1. Does a six-month-old client still parse this message?
2. Does a six-month-old daemon still send something this client accepts?

If you can't answer both with yes, the change isn't done.

## The feature contract: per feature, gated once

Features don't have to work across versions. A new feature usually needs
a new daemon capability, and old daemons don't have it.

The client checks for the capability and either runs the feature or tells
the user to update the host.

- **No fallback paths.** Don't build a degraded version of the feature
  for old daemons. Don't fan out across legacy RPCs to simulate a
  capability that isn't there. The user updates or doesn't get the
  feature.
- **No defensive branches spread through the feature.** Detection happens
  in one place, and everything downstream reads a clean shape.
- Capability flags live in `features` on the `server_info` message
  (`ServerFeatures` in `crates/agents-daemon/src/protocol.rs`).

The advertised flags (kept honest by the drift test in
`crates/agents-daemon/tests/rpc_index.rs`, which extracts the
struct fields and `Default` values from `protocol.rs`):

<!-- server-features:begin -->
| Flag | Advertised |
| --- | --- |
| `ownedSubscriptions` | `true` |
| `dottedRpc` | `true` |
| `agentStream` | `true` |
| `rustDaemon` | `true` |
| `daemonPasswordManagement` | `true` |
| `daemonPairing` | `true` |
| `daemonCredentials` | `true` |
| `daemonConfig` | `true` |
| `pluginRuntime` | `true` |
| `skills` | `true` |
| `hostRegistry` | `true` |
| `forgeGithub` | `true` |
| `forgeGitlab` | `true` |
| `forgeGitea` | `true` |
| `connectedHosts` | `true` |
| `hostMultiplexing` | `true` |
| `workspaceGitStatus` | `true` |
| `workspaceFileObservation` | `true` |
| `workspaceScriptRun` | `true` |
| `workspaceTitleSet` | `true` |
| `workspacePinSet` | `true` |
| `workspaceLabels` | `true` |
| `daemonServicePrincipals` | `true` |
| `autoArchive` | `true` |
| `metadataUpdate` | `true` |
| `agentPermissionRespond` | `true` |
| `timelineFreshnessCheck` | `true` |
| `providerSwitch` | `true` |
| `timelineRewind` | `true` |
| `agentRequestReceipts` | `true` |
| `workspaceRequestReceipts` | `true` |
| `timelineRewindOperations` | `true` |
| `agentLifecycleControls` | `true` |
| `nativeWorktree` | `true` |
| `workspaceRecovery` | `true` |
| `workspaceArchiveLane` | `true` |
| `agentFork` | `true` |
| `agentMessageQueue` | `true` |
| `agentQueueTrack` | `true` |
| `agentQueueCursorSync` | `true` |
| `nonAgentMessageQueue` | `true` |
| `agentActiveTurnBehaviors` | `true` |
| `backgroundAgents` | `true` |
| `backgroundWorkspaces` | `true` |
| `hubAgentRpc` | `true` |
| `selectiveAgentTimeline` | `true` |
| `providerCatalog` | `true` |
| `wholeTurnTimeline` | `true` |
| `projectedSubagentTimeline` | `false` |
| `canonicalSubmittedPrompts` | `false` |
| `cliAgentRouting` | `true` |
<!-- server-features:end -->

Existing functionality keeps working across versions. Never gate an
established request on a new enhancement: negotiate the optional
enhancement at the client boundary and preserve the existing request for
older hosts. Whole-turn pagination can require a capability; reading
conversation history cannot.

## Client capability ownership

No client ships in this repo: UIs and other consumers are external
products that talk to the daemon over this wire (or to the MCP
server). The daemon cannot enforce their half of the contract, so it
is stated here for consumer authors:

- Ignore unknown fields, unknown feature flags, and unknown message
  types. A newer daemon will send all three.
- Treat a missing feature flag as `false`. Gate a feature on its flag
  once, in one place, and tell the user to update the host when it is
  absent; do not probe by sending the new request and reading errors.
- Do not require fields a daemon of the version you claim to support
  does not send, and do not send wrong-typed envelope fields hoping
  for leniency: the envelope parse is strict (above).
- A client advertises the protocol behavior it implements, in one
  place, and implements the associated subscription or decoding
  behavior there. A schema accepting a message does not establish
  support for its delivery semantics.

Subscriptions own their network membership, release it on unsubscribe,
and restore it after reconnect. Raw message observers inspect traffic
without requesting streams. Caches and which agents are visible remain
caller-owned.

## Every shim is tagged and dated

A shim that exists for old-client or old-daemon support carries a comment
naming it, the version it arrived in, and when it can go:

```rust
// COMPAT(workspaceFileEditing): added in v0.2.0, remove after 2027-01-18 once daemon floor >= v0.2.0.
```

`rg "COMPAT\("` is where the tagged backlog lives, so:

- One tag per shim, at the site that has to be deleted.
- Give it a name, a version, and a removal condition or date. Six months
  out is the usual default.
- Never bury compatibility in an untagged fallback. Untagged back-compat
  never gets removed, because nobody can find it.

That is the rule for new shims, not a claim about the tree today:
the grep also hits legacy kernel-module tags carried over from the
port (some without a version or removal condition) and references to
tags rather than shim sites, and nothing proves every existing
fallback is tagged. Treat the grep as the starting point for a
cleanup audit, not as proof the backlog is complete.

When a tag's condition is met, delete the shim and the tag in the same
change.

## QA

Tests don't fully cover compatibility. If you touched the wire protocol,
say in the pull request why an older client still parses your message and
why an older daemon still satisfies your client. See [qa.md](qa.md).
