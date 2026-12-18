# RPC Namespacing

The methods that exist today are listed in [rpc-index.md](rpc-index.md);
this doc is the naming rule for adding new ones.

New WebSocket session RPCs use dotted names with the direction as the final segment. The
`checkout.*` names in this doc are hypothetical examples of the shape — no `checkout.*` RPC
exists; forge operations today are `forge.github.*` / `forge.gitlab.*` / `forge.gitea.*`:

```text
checkout.forge.set_auto_merge.request;
checkout.forge.set_auto_merge.response;
```

The namespace reads left to right:

- Domain: `checkout`
- Namespace segment: `forge`
- Operation: `set_auto_merge`; this segment is a verb, not a noun. If you would name an RPC `noun.request`, name it `get_noun.request` instead.
- Direction: `request` or `response`

Use dots, not slashes. Dots are protocol namespaces; slashes imply paths or transport routing.

## Request/Response Pairs

For ordinary correlated RPCs, a `.request` has a matching `.response` with the same prefix. A daemon client may derive the response type mechanically:

```text
checkout.forge.set_auto_merge.request;
// -> checkout.forge.set_auto_merge.response
```

A finite streaming request can emit `.update` messages before its terminal `.response`.
`usage.list_reports.request` uses this shape: each `.update` carries one settled report, and
`.response` carries the request-level error or `null`. All three share `requestId`; no updates
follow the response. An empty successful stream is an empty list. Register updates as replies
of the originating request so source-owned delivery routes them to the requesting connection.

Most new RPCs should follow these shapes. If a request does not have a one-to-one terminal response, call that out in the code near the wire type.

## Message Shape

Requests keep their parameters at the top level:

```json
{
  "type": "checkout.forge.set_auto_merge.request",
  "cwd": "/repo",
  "enabled": true,
  "mergeMethod": "squash",
  "requestId": "req_123"
}
```

Responses put correlated result data under `payload`:

```json
{
  "type": "checkout.forge.set_auto_merge.response",
  "payload": {
    "cwd": "/repo",
    "enabled": true,
    "success": true,
    "error": null,
    "requestId": "req_123"
  }
}
```

Keep `requestId` in both request and response payloads. It is the correlation key.
`type` and `requestId` are each at most 256 bytes without control characters;
anything past that is refused (`invalid_request` after admission) without
echoing the oversize value.

## Forge Namespacing

Forge RPCs currently use forge-specific names (`forge.github.*`, `forge.gitlab.*`, `forge.gitea.*`; see [forge-providers.md](forge-providers.md)). A forge-neutral name belongs here only when the behavior is genuinely forge-neutral — a
hypothetical `checkout.forge.*` operation whose request/response shape is forge-neutral and
whose implementation dispatches through the forge resolver. No such RPC exists today; do not
put GitHub-specific enums or semantics into a forge-neutral name if one is added.

## Compatibility

No flat RPC names are accepted: every RPC is a dotted `.request`/`.response` pair. The only
non-dotted messages are the handshake and envelope shapes (`hello`, `hello.rejected`, `session`,
`ping`/`pong`, `rpc_error`) and server fan-out events (`agent.stream.update`, `agent.update`,
`agent.removed`, `agent.queue.changed`, …).

Do not add flat names. When adding RPCs, keep protocol compatibility rules in mind:

- Add the new names first.
- Gate new feature behavior through `server_info.features.*` when an old host cannot support it.
- Keep old names accepted until the compatibility window expires.
- Mark shims with `COMPAT(...)` and a removal date.
