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

- New fields are optional on read, with a sensible default. In serde
  terms: `#[serde(default)]` or `Option<T>`, never a bare required field
  added to an existing message.
- Never flip optional to required, remove a field, or narrow a type.
  `String` to an enum and nullable to non-null are both narrowing.
- A field you stop sending stays accepted. You stop writing it, you don't
  stop reading it.
- Wire objects ignore keys they do not know. Never add
  `#[serde(deny_unknown_fields)]` to a type that reads another process's
  data. Strict objects belong to local files that should reject typos.
- An unknown variant inside a list costs one element: an unrecognized tag
  or enum value inside an array drops that element and keeps the
  message. Outside an array, the reader drops that one message. Skipping
  is not support — when an old reader must see something for the feature
  to make sense, gate the new value at serialization.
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

Existing functionality keeps working across versions. Never gate an
established request on a new enhancement: negotiate the optional
enhancement at the client boundary and preserve the existing request for
older hosts. Whole-turn pagination can require a capability; reading
conversation history cannot.

## Client capability ownership

A client advertises the protocol behavior it implements, in one place,
and implements the associated subscription or decoding behavior there. A
schema accepting a message does not establish support for its delivery
semantics.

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

`rg "COMPAT\("` is the full cleanup backlog, so:

- One tag per shim, at the site that has to be deleted.
- Give it a name, a version, and a removal condition or date. Six months
  out is the usual default.
- Never bury compatibility in an untagged fallback. Untagged back-compat
  never gets removed, because nobody can find it.

When a tag's condition is met, delete the shim and the tag in the same
change.

## QA

Tests don't fully cover compatibility. If you touched the wire protocol,
say in the pull request why an older client still parses your message and
why an older daemon still satisfies your client. See [qa.md](qa.md).
