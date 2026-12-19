# Custom Provider Configuration

> **Status:** `extends`/`label`/`description`/`order`/`command`/
> `args`/`env`/`models` overrides are wired into the provider
> registry (daemon, CLI, and MCP all load them from
> `agents.providers`); `agentsTools` is enforced on the MCP
> catalog surface: launch `agents-mcp --provider <id>` and the
> resolved policy (`daemon.tools` ∩ that provider's
> `agentsTools`) filters both `tools/list` and `tools/call`.
> Daemon-launched sessions receive an injected agents-core MCP server
> (`--provider <id> --caller-agent <id>`) unless policy or
> `options.supportsMcpServers: false` opts out. Check
> `agents provider ls` for what the current build offers. A
> `daemon.config.update` patch touching `agents.providers` rebuilds
> the provider registry live (new/changed providers apply to new
> sessions and catalogs without a daemon restart; idle sessions of
> a removed/disabled provider are evicted and closed, and so are
> idle sessions of a same-id provider whose config changed — each
> provider carries a config fingerprint, a hash of its override
> JSON and resolved `extends` plus resolved env, so patching one
> provider's env/command/models/options respawns its idle sessions
> under the new config on the next turn while unchanged providers
> keep their live sessions across the rebuild-all; a mid-turn or
> permission-pending session finishes first and is evicted once
> idle, and retired clients shut down at daemon stop so shared
> processes such as OpenCode serve do not orphan). The injected MCP server
> re-fingerprints `config.json` per `tools/list`/`tools/call`
> and applies provider and tool-policy changes the same way,
> so an already-running agent session sees them without a
> restart (docs/mcp.md). Editing `config.json` directly still
> needs a daemon restart to rebuild the daemon's registry.
> `enabled: false` hides a provider; `models` accepts bare ids
> or `{id, label, description, isDefault, thinkingOptions}`
> objects, and configured models replace runtime discovery
> (including for ACP providers). An entry that cannot register
> as written — invalid id, unknown `extends`, `extends: "acp"`
> without a `command`, an empty `command`, a near-miss typo key
(`extend`, `enable: false`, `envPassthrough` — the diagnostic
names the likely key; far unknown keys stay preserved), an
invalid catalog config (a blank or duplicate model id in
`models`/`additionalModels`, more than one `isDefault: true`
model in one list, or a blank/duplicate `thinkingOptions` id), or
`omp` (below) —
> is logged by the daemon at startup and listed by
> `agents provider ls` / `provider.list` as an unavailable
> provider carrying the reason in its `error` field; it is
> never silently dropped. That includes a broken entry for a
> built-in id (e.g. `claude` with `enable: false`): the
> built-in is unregistered, so `create`/`run --provider claude`
> refuse instead of running the default `claude` behind the
> error, `provider doctor claude` reports `broken-config`, and
> the listing carries `available: false` with `runnable: false`.
> Catalog-only bases (`muse`, including customs extending it)
> likewise list `runnable: false` in `provider ls --json`,
> `provider catalog --json`, and `provider.list` even when the
> binary makes them `available: true`; runnable providers list
> `runnable: true`. Providers with an explicit `order`
> list first, ascending; unordered providers follow
> alphabetically. The rest of this file is partly the upstream
> target contract: `omp`, `options.*` beyond
> `supportsMcpServers`/`rpcTimeoutMs`/`clientCapabilities` and
> the provider option keys below, OpenCode v2 server reuse,
> are NOT wired in the Rust
> build yet — unknown fields are preserved on load/save but
> have no effect. Claude settings.json model discovery
> (below) is wired for the built-in `claude` provider.

Custom agent providers are configured through `config.json` in the core home (`$AGENTS_CORE_HOME/config.json`, typically `~/.agents-core/config.json`). You can extend built-in providers with different API backends, add ACP-compatible agents, set custom binaries, disable providers, and create multiple profiles for the same underlying provider.

Provider definitions live under `agents.providers` in config.json:

```json
{
  "version": 1,
  "agents": {
    "providers": {
      "provider-id": { ... }
    }
  }
}
```

Provider IDs must be lowercase alphanumeric with hyphens (`/^[a-z][a-z0-9-]*$/`).

Each provider catalog refresh waits up to 2 minutes. If a provider loads many plugins or a large
agent catalog during startup, raise the limit in milliseconds:

```json
{
  "agents": {
    "catalogRefreshTimeoutMs": 180000
  }
}
```

The limit applies independently to every provider refresh and covers availability plus the entire
catalog probe. `AGENTS_CORE_PROVIDER_REFRESH_TIMEOUT_MS` sets it when the config field is absent.
The maximum is 3600000 ms (1 hour): config patches above it are rejected, and hand-edited or
environment values above it are clamped to it.

## Provider options

Set provider defaults in `agents.providers.<id>.options`. At agent creation, use
`providerOptions` on the wire. It is an opaque JSON object: the provider
owns validation and application.
Claude, Codex, and OpenCode are the only drivers that consume it
(capability `supportsProviderOptions`, see
[providers.md](providers.md)); they reject unknown keys and ill-typed
values with a key-specific creation error. Every other provider (Pi,
ACP including `opencode-acp`, mock, Muse, and profiles extending any
of them) rejects any non-`null` value key-specific at agent creation
and again at session creation/resume, instead of silently ignoring
the record. Legacy `featureValues` fold under `providerOptions`
(explicit options win) and are validated as part of the same merged
record, so they reject the same way. Absent and empty records pass
everywhere, and `null`-only records pass non-consuming providers
(and consuming providers for their known keys): `null` means
"unset" (below).

The daemon deep-merges the agent's options over the provider defaults at each
session launch or resume. Plain objects merge recursively; arrays, scalars, and
`null` replace the base value. Only the agent's own options are persisted, so edits
to provider defaults apply on the next launch or resume. A profile inherits its
base provider's options unless it sets its own options record.

```json
{
  "agents": {
    "providers": {
      "codex": {
        "options": { "sandbox_mode": "read-only", "approval_policy": "never" }
      }
    }
  }
}
```

A `null` value means "unset" for every key, so an agent can clear a
provider default with `null` (an unknown key still rejects even with
a `null` value on Claude/Codex/OpenCode: `null` clears a known
default, it does not make a typo'd key known). The core-owned keys
`supportsMcpServers`, `rpcTimeoutMs`, and `clientCapabilities` in
`agents.providers.<id>.options` never reach the provider.
`rpcTimeoutMs` is consumed only for Pi (a positive integer;
anything else is a registry diagnostic, below), so a Pi profile
may set `options.rpcTimeoutMs` and every other base rejects it
the same way. `supportsMcpServers` must be a boolean (`null`
means unset): an ill-typed value such as `"false"` or `0` is a
registry diagnostic naming the field instead of silently
reading as supported and injecting MCP servers. `clientCapabilities` has no consumer on any base
and is stored for forward compatibility. Validation runs on
the merged record at agent creation, before the agent record exists, so a bad key in provider
defaults — including any non-`null` default on a provider that
consumes no options — is also a creation error naming the key
(`providerOptions.<key>: ...`). Schedule `new-agent` targets carry
the same `providerOptions`/`featureValues` objects and pass them to
each run's agent creation; schedule creation itself does not
provider-check them (the provider may register later), so an
unsupported target records a failed run at tick time.

Known keys per provider (anything else is rejected for these three; every other provider rejects all non-`null` keys):

| Provider | Keys | Applied as |
| --- | --- | --- |
| Codex | `sandbox_mode` (`read-only`/`workspace-write`/`danger-full-access`), `approval_policy` (`untrusted`/`on-failure`/`on-request`/`never` or a granular object), `service_tier`, `fast_mode` (legacy boolean, converts to `service_tier` `fast`/`default`; explicit `service_tier` wins), `plan_mode` (boolean), `model_reasoning_effort`, `model_verbosity` (`low`/`medium`/`high`), `personality` (`none`/`friendly`/`pragmatic`), `web_search` (`disabled`/`cached`/`live` or boolean), `sandbox_workspace_write`, `features`, `shell_environment_policy` (objects) | AppServer thread `config` on `thread/start`, `thread/resume`, and `thread/fork`, merged with the session MCP servers (`config.mcp_servers`); `sandbox_mode`/`approval_policy` also override the mode preset's `sandbox`/`approvalPolicy`, `service_tier` sets the turn `serviceTier`, `plan_mode` folds into `features.plan_mode`; explicit `model_reasoning_effort` wins over `thinkingOptionId`, which fills it when unset |
| Claude | `ultracode` (boolean), `effort` (`low`/`medium`/`high`/`xhigh`/`max`), `permissionMode`, `allowedTools`, `disallowedTools` (string arrays), `maxTurns` (positive integer), `appendSystemPrompt`, `settings` (object or string) | Launch argv: `--effort` (explicit `effort` wins over `thinkingOptionId`, which wins over `ultracode: true` raising effort to `xhigh`), `--permission-mode` (overrides the mode preset), `--allowedTools`/`--disallowedTools`, `--max-turns`, `--append-system-prompt` (merged after the composed `systemPrompt`/`daemon.appendSystemPrompt`), `--settings` |
| OpenCode | `agent`, `variant`, `system`, `tools` (object of booleans), `title` | Serve prompt body fields (`agent` overrides the mode's agent; `variant` is not the `thinkingOptionId` selection, which OpenCode serve rejects — providers.md; `system` merged after the composed `systemPrompt`/`daemon.appendSystemPrompt`); `title` names the session at creation. The one-shot `opencode run` fallback carries only `agent`/`variant`/`title` as argv, so non-`null` `system`/`tools` reject key-specific there |

The mode-overriding keys (`permissionMode`,
`approval_policy`/`sandbox_mode`, `agent`) also bound
`set_mode`: a selection the option would undo refuses
naming the key, and an option equal to the target preset
passes. See the Modes note in
[providers.md](providers.md) for the adapter contract.

---

## Table of Contents

- [Extending a built-in provider](#extending-a-built-in-provider)
- [OpenCode with an existing v2 server](#opencode-with-an-existing-v2-server)
- [Z.AI (Zhipu) coding plan](#zai-zhipu-coding-plan)
- [Alibaba Cloud (Qwen) coding plan](#alibaba-cloud-qwen-coding-plan)
- [Codex with a custom OpenAI-compatible endpoint](#codex-with-a-custom-openai-compatible-endpoint)
- [Multiple profiles for the same provider](#multiple-profiles-for-the-same-provider)
- [Custom binary for a provider](#custom-binary-for-a-provider)
- [Disabling a provider](#disabling-a-provider)
- [ACP providers](#acp-providers)
- [Provider override reference](#provider-override-reference)

---

## Extending a built-in provider

Use `extends` to create a new provider entry that inherits from a built-in provider (claude, codex, copilot, antigravity, opencode, pi, mock, muse, and the other built-in ACP providers cursor, kimi, kiro, trae, opencode-acp). Extending `mock` gives a custom mock (doctor `ok`); extending `muse` stays catalog-only (doctor `catalog-only`, `runnable: false` in provider listings, run unavailable), like the built-in. Fields the base never reads are not silently ignored: a `mock`-base entry's `command`/`args`/`env`/`envPassThrough`/`models`/`additionalModels`, a `muse`-base entry's launch fields (`command`/`args`/`env`/`envPassThrough`; its models do reach the catalog), and `options.rpcTimeoutMs` on any base except Pi make the entry list unavailable with an `error` naming the fields, and classify stored-no-consumer in config patches ([data-model.md](data-model.md)). Remove the fields or extend a base that consumes them. Extending copilot/antigravity (or overriding those ids) stays on the ACP driver with your command/env/models applied. `omp` is not wired yet: an `omp` entry or `extends: "omp"` lists with an `error` saying so instead of registering. The new provider gets its own entry in the provider list, with its own label, environment, and model definitions.

```json
{
  "agents": {
    "providers": {
      "my-claude": {
        "extends": "claude",
        "label": "My Claude",
        "description": "Claude with custom API endpoint",
        "env": {
          "ANTHROPIC_API_KEY": "sk-ant-...",
          "ANTHROPIC_BASE_URL": "https://my-proxy.example.com/v1"
        }
      }
    }
  }
}
```

Fields for custom providers:

- `extends` — which built-in provider to inherit from (or `"acp"`);
  required for a new custom id, optional when overriding a built-in id
  (it then defaults to that id)
- `label` — display name (optional; falls back to the id)

See [Codex with a custom OpenAI-compatible endpoint](#codex-with-a-custom-openai-compatible-endpoint) below for the dedicated Codex example.

---

## OpenCode with an existing v2 server

> **Not wired in the Rust build yet.** The
> `AGENTS_CORE_OPENCODE_SERVER_URL` / `_PASSWORD` / `_BRIDGE_*`
> variables below are not read; the core always starts its own
> `opencode serve` helper. This section is the upstream target
> contract.

the core first uses an explicitly configured server, then a healthy locally registered OpenCode v2 service, then starts its own helper. It never stops a reused service. To select a server explicitly, set its URL in the provider environment:

```json
{
  "agents": {
    "providers": {
      "opencode": {
        "env": {
          "AGENTS_CORE_OPENCODE_SERVER_URL": "http://127.0.0.1:4096",
          "AGENTS_CORE_OPENCODE_SERVER_PASSWORD": "<server password>"
        }
      }
    }
  }
}
```

`AGENTS_CORE_OPENCODE_SERVER_URL` must be an absolute `http` or `https` URL. Omit `AGENTS_CORE_OPENCODE_SERVER_PASSWORD` when the server has no authentication; when set, the core authenticates with HTTP Basic auth as `opencode`.

A configured URL takes precedence even when unreachable; the core reports the connection error. The local service registration supplies its own authentication. For a discovered local service, the core installs its bridge package in OpenCode's watched global plugin directory without changing the existing configuration. Refresh reads the existing service's catalogs without starting another server.

An explicitly configured server needs the bridge installed separately. Connect once and start a session: the setup error gives the local package directory. Copy that directory to the server's OpenCode global `plugins` directory, then retry. For a server on another machine, set `AGENTS_CORE_OPENCODE_BRIDGE_PORT` in the core OpenCode provider environment before starting the core, and set `AGENTS_CORE_OPENCODE_BRIDGE_URL` to the URL the OpenCode server can use to reach that port. For example, an SSH reverse tunnel can expose the core loopback port on the OpenCode host. The bridge token is exchanged through the OpenCode connection and is not written into the plugin package.

Agent MCP servers and per-agent environment work on a reused server with OpenCode 2.0.29 or newer. the core connects each agent's MCP servers itself and shows their tools only to that agent and its subagents. Other agents in the same directory and your own OpenCode sessions do not see them. The agent's environment applies to its shell commands, its subagents, and its stdio MCP servers.

The provider `env` configures the OpenCode process. When it sets variables other than the connection variables above and `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, or `OPENCODE_CONFIG_DIR`, the core ignores a registered service and starts its own helper. With an explicit URL, the core reports those variables as an error.

---

## Z.AI (Zhipu) coding plan

[Z.AI](https://z.ai) is a Chinese AI company (Zhipu AI) that offers an Anthropic-compatible API endpoint. Their GLM Coding Plan provides flat-rate access to GLM models through Claude Code's Anthropic API protocol. These are **not** Anthropic Claude models — they are Zhipu's own GLM models exposed through an Anthropic-compatible API.

### Setup

1. Register at [z.ai](https://z.ai) and subscribe to a coding plan
2. Create an API key from the Z.AI dashboard
3. Add a provider entry in config.json:

```json
{
  "agents": {
    "providers": {
      "zai": {
        "extends": "claude",
        "label": "ZAI",
        "env": {
          "ANTHROPIC_AUTH_TOKEN": "<your-zai-api-key>",
          "ANTHROPIC_BASE_URL": "https://api.z.ai/api/anthropic",
          "API_TIMEOUT_MS": "3000000"
        },
        "disallowedTools": ["WebSearch"],
        "models": [
          { "id": "glm-4.5-air", "label": "GLM 4.5 Air" },
          { "id": "glm-5-turbo", "label": "GLM 5 Turbo", "isDefault": true },
          { "id": "glm-5.1", "label": "GLM 5.1" }
        ]
      }
    }
  }
}
```

### Available models

| Model         | Tier                |
| ------------- | ------------------- |
| `glm-5.1`     | Advanced (flagship) |
| `glm-5-turbo` | Advanced            |
| `glm-4.7`     | Standard            |
| `glm-4.5-air` | Lightweight         |

### Notes

- `ANTHROPIC_AUTH_TOKEN` is used instead of `ANTHROPIC_API_KEY` — this is the z.ai API key
- The `API_TIMEOUT_MS` env var extends the request timeout (z.ai can be slower than direct Anthropic)
- If you get auth errors, run `/logout` inside Claude Code before switching to the z.ai provider
- Web search (`WebSearch` tool) is an Anthropic-only server-side feature — third-party endpoints don't support it. Add `"disallowedTools": ["WebSearch"]` to avoid errors.
- Automated setup is also available: `npx @z_ai/coding-helper`
- Official docs: [docs.z.ai/devpack/tool/claude](https://docs.z.ai/devpack/tool/claude)

---

## Alibaba Cloud (Qwen) coding plan

[Alibaba Cloud Model Studio](https://www.alibabacloud.com/en/campaign/ai-scene-coding) offers a coding plan that routes Claude Code requests to Qwen models through an Anthropic-compatible API. Like z.ai, these are **not** Anthropic Claude models.

### Setup

1. Go to the [Coding Plan page](https://modelstudio.console.alibabacloud.com/ap-southeast-1/?tab=globalset#/efm/coding_plan) on Alibaba Cloud Model Studio (Singapore region)
2. Subscribe to the Pro plan ($50/month)
3. Obtain your plan-specific API key (format: `sk-sp-xxxxx`) — this is different from a standard Model Studio key
4. Add a provider entry in config.json:

```json
{
  "agents": {
    "providers": {
      "qwen": {
        "extends": "claude",
        "label": "Qwen (Alibaba)",
        "env": {
          "ANTHROPIC_AUTH_TOKEN": "sk-sp-<your-coding-plan-key>",
          "ANTHROPIC_BASE_URL": "https://coding-intl.dashscope.aliyuncs.com/apps/anthropic"
        },
        "disallowedTools": ["WebSearch"],
        "models": [
          { "id": "qwen3.5-plus", "label": "Qwen 3.5 Plus", "isDefault": true },
          { "id": "qwen3-coder-next", "label": "Qwen 3 Coder Next" },
          { "id": "kimi-k2.5", "label": "Kimi K2.5" }
        ]
      }
    }
  }
}
```

### API endpoints

| Mode                            | Base URL                                                    |
| ------------------------------- | ----------------------------------------------------------- |
| Coding plan (subscription)      | `https://coding-intl.dashscope.aliyuncs.com/apps/anthropic` |
| Pay-as-you-go (no subscription) | `https://dashscope-intl.aliyuncs.com/apps/anthropic`        |

For pay-as-you-go, use `ANTHROPIC_API_KEY` with a standard Model Studio key (`sk-xxxxx`) instead of `ANTHROPIC_AUTH_TOKEN`.

### Available models

**Recommended for coding plan:**

| Model              | Notes                       |
| ------------------ | --------------------------- |
| `qwen3.5-plus`     | Vision capable, recommended |
| `qwen3-coder-next` | Optimized for coding        |
| `kimi-k2.5`        | Vision capable              |
| `glm-5`            | Zhipu GLM                   |
| `MiniMax-M3`       | MiniMax                     |

**Additional models (pay-as-you-go):**
`qwen3-max`, `qwen3.5-flash`, `qwen3-coder-plus`, `qwen3-coder-flash`, `qwen3-vl-plus`, `qwen3-vl-flash`

### Notes

- API keys must be created in the **Singapore region**
- The coding plan is for personal use only in interactive coding tools
- Web search (`WebSearch` tool) is an Anthropic-only server-side feature — third-party endpoints don't support it. Add `"disallowedTools": ["WebSearch"]` to avoid errors.
- Official docs: [alibabacloud.com/help/en/model-studio/claude-code-coding-plan](https://www.alibabacloud.com/help/en/model-studio/claude-code-coding-plan)

---

## Codex with a custom OpenAI-compatible endpoint

Codex talks to OpenAI's Responses API by default. Custom providers that extend `"codex"` can point Codex at any OpenAI-compatible endpoint (OpenRouter, LiteLLM, vLLM, llama.cpp server, an internal gateway, etc.) by setting `OPENAI_BASE_URL` and `OPENAI_API_KEY` in the provider `env`.

the core passes those variables through to the Codex app-server process **and** maps them into Codex's thread config under `model_provider` / `model_providers`, because Codex reads provider routing from config rather than from `OPENAI_BASE_URL` alone. The generated Codex provider key is `agents-core:<provider-id>`, so a core provider such as `ollama` does not override a Codex built-in. Existing custom sessions created with a non-built-in provider key remain available in Import session. Native Codex conversations using a built-in key stay separate from a custom provider of the same name.

### Setup

```json
{
  "agents": {
    "providers": {
      "my-codex": {
        "extends": "codex",
        "label": "My Codex",
        "description": "Codex via custom OpenAI-compatible endpoint",
        "env": {
          "OPENAI_API_KEY": "sk-...",
          "OPENAI_BASE_URL": "https://custom-relay.example.com"
        },
        "models": [{ "id": "custom-model", "label": "Custom Model", "isDefault": true }]
      }
    }
  }
}
```

### What the core wires up

Under the hood, for each custom Codex provider the core injects this into Codex's config:

```toml
model_provider = "agents-core:my-codex"

[model_providers."agents-core:my-codex"]
name = "My Codex"
base_url = "https://custom-relay.example.com/v1"
wire_api = "responses"
env_key = "OPENAI_API_KEY"
requires_openai_auth = false
```

- `base_url` — taken from `OPENAI_BASE_URL`. If it does not already end in `/v1`, the core appends `/v1`. Trailing slashes are stripped.
- `wire_api` — always `"responses"` (OpenAI Responses API protocol).
- `env_key` — set to `"OPENAI_API_KEY"` when that env var is present and non-empty, so Codex reads the key from the same env var the core passes through.
- `requires_openai_auth` — forced to `false` when `OPENAI_API_KEY` is provided, so Codex skips its built-in OpenAI login flow. Without a key, `env_key` and `requires_openai_auth` are omitted.

Secret-looking environment variables (`*_API_KEY`, `*_TOKEN`, `*_SECRET`, cloud credentials, ...) are stripped from provider children by default, so a custom key name set in the daemon's environment does **not** reach the provider on its own. Declare it in `envPassThrough` to pass that one variable to this provider's child only, without writing the secret into `config.json`:

```json
{ "envPassThrough": ["ULTRA_API_KEY"] }
```

An explicit `env` entry of the same name wins. Daemon secrets (the daemon password, forge tokens such as `GH_TOKEN`) are refused even when declared. A declared name that is unset in the daemon environment is logged at startup and skipped.

This mapping is implemented in the AppServer driver (thread `config` on `thread/start`, `thread/resume`, and `thread/fork`, merged with `providerOptions` and MCP servers) and in the one-shot `codex exec` fallback (`-c` overrides), and is covered by mock-wire tests capturing the exact params.

### Notes

- The endpoint must speak the OpenAI **Responses API**, not just chat completions. Many gateways (OpenRouter, LiteLLM) support both — pick the Responses-compatible route.
- Set `models` explicitly. Custom endpoints expose their own model IDs (`anthropic/claude-opus-4-7`, `qwen/qwen3-coder`, `local/llama`, etc.), and the core does not discover them automatically for Codex.
- To run multiple endpoints side-by-side, define multiple entries that each extend `"codex"` with different IDs, labels, and env. Each appears as its own provider in the app.
- If you only want to override the binary (e.g. a nightly Codex build) without changing the endpoint, omit `OPENAI_BASE_URL` and use `command` instead — see [Custom binary for a provider](#custom-binary-for-a-provider).

---

## Multiple profiles for the same provider

You can create multiple entries that extend the same built-in provider. Each gets its own entry in the provider list with independent credentials, models, and environment.

"Profile" here means a provider alias, and it is not an **Agent profile** — that is a named bundle of provider, model, mode, thinking option and features, stored under `daemon.agentProfiles`. See [glossary.md](glossary.md) for all four senses of the word.

Example: two different Anthropic accounts as separate profiles:

```json
{
  "agents": {
    "providers": {
      "claude-work": {
        "extends": "claude",
        "label": "Claude (Work)",
        "description": "Work Anthropic account",
        "env": {
          "ANTHROPIC_API_KEY": "sk-ant-work-..."
        }
      },
      "claude-personal": {
        "extends": "claude",
        "label": "Claude (Personal)",
        "description": "Personal Anthropic account",
        "env": {
          "ANTHROPIC_API_KEY": "sk-ant-personal-..."
        }
      }
    }
  }
}
```

Each profile appears as a separate provider in the provider catalog. You can select which one to use when launching an agent.

You can also combine profiles with model overrides to pin specific models per profile:

```json
{
  "agents": {
    "providers": {
      "claude-fast": {
        "extends": "claude",
        "label": "Claude (Fast)",
        "models": [{ "id": "claude-sonnet-4-6", "label": "Sonnet 4.6", "isDefault": true }]
      },
      "claude-smart": {
        "extends": "claude",
        "label": "Claude (Smart)",
        "models": [{ "id": "claude-opus-4-6", "label": "Opus 4.6", "isDefault": true }]
      }
    }
  }
}
```

---

## Custom binary for a provider

Override the command used to launch any provider with the `command` field. This is an array where the first element is the binary and the rest are arguments.

### Override a built-in provider's binary

```json
{
  "agents": {
    "providers": {
      "claude": {
        "command": ["/opt/claude-nightly/claude"]
      }
    }
  }
}
```

### Use a custom wrapper script

```json
{
  "agents": {
    "providers": {
      "claude": {
        "command": ["/usr/local/bin/my-claude-wrapper", "--verbose"]
      }
    }
  }
}
```

### Custom binary on a derived provider

```json
{
  "agents": {
    "providers": {
      "my-codex": {
        "extends": "codex",
        "label": "Codex (Custom Build)",
        "command": ["/home/user/codex-dev/target/release/codex"]
      }
    }
  }
}
```

The `command` array completely replaces the default command for that provider. The binary must exist on the system — the core checks for its availability and will mark the provider as unavailable if not found. A binary installed after the daemon started is picked up without a restart: availability, session create, and resume re-resolve while the binary is still missing.

### OMP profiles and Pi-compatible forks

Upstream, OMP ships as a first-class built-in provider option, disabled by default. The OMP adapter is **not wired in this Rust build yet**: enabling it (or extending it) does not register a provider — the entry lists in `agents provider ls` / `provider.list` with an `error` stating that, and the daemon logs the same warning at startup. The upstream shape is:

```json
{
  "agents": {
    "providers": {
      "omp": { "enabled": true }
    }
  }
}
```

Custom OMP profiles upstream extend `omp` and inherit the OMP adapter's `rpc-ui` approvals, native host tools, provider-managed subagents, and import behavior. That profile shape is not wired here either:

```json
{
  "agents": {
    "providers": {
      "omp-work": {
        "extends": "omp",
        "label": "Oh My Pi (Work)",
        "command": ["omp"],
        "env": {
          "XDG_CONFIG_HOME": "~/.config/omp-work",
          "XDG_STATE_HOME": "~/.local/state/omp-work"
        },
        "options": {
          "sessionDir": "~/.local/state/omp-work/omp/agent/sessions",
          "rpcTimeoutMs": 60000,
          "smolModel": "openai/gpt-5-mini",
          "slowModel": "anthropic/claude-opus-4-1",
          "planModel": "openai/o3"
        }
      }
    }
  }
}
```

`options.sessionDir` is used only for importing sessions that were started outside the core. If `command` or XDG env vars move OMP's state directory, set `options.sessionDir` to the resulting OMP JSONL session directory; launching and resuming still go through the configured command. OMP waits 20 seconds for its initial `ready` frame and 60 seconds for later control-plane RPCs by default. `options.rpcTimeoutMs` overrides both deadlines.

For other providers that keep Pi's `--mode rpc` API but write sessions somewhere else, extend `pi`, replace the command, and provide the JSONL session directory:

```json
{
  "agents": {
    "providers": {
      "my-pi-fork": {
        "extends": "pi",
        "label": "My Pi Fork",
        "command": ["my-pi-fork"],
        "options": {
          "sessionDir": "~/.my-pi-fork/sessions",
          "rpcTimeoutMs": 60000
        }
      }
    }
  }
}
```

`options.sessionDir` is **not wired in the Rust build yet**
(session import is not ported); the field is preserved but has
no effect. This session directory is also import-only upstream. Launching and resuming still go through the configured command, so this example resumes with `my-pi-fork --mode rpc --session <session-file>`. `options.rpcTimeoutMs` overrides the 60-second Pi control-plane RPC deadline.

---

## Disabling a provider

Set `enabled: false` to hide a provider from the provider list. The provider will not appear in the app or CLI.

```json
{
  "agents": {
    "providers": {
      "copilot": { "enabled": false },
      "codex": { "enabled": false }
    }
  }
}
```

This works for both built-in and custom providers. To re-enable, set `enabled: true` or remove the `enabled` field entirely. Most providers are enabled by default; OMP is intentionally disabled by default and requires `enabled: true`.

---

## ACP providers

The [Agent Client Protocol (ACP)](https://agentclientprotocol.com) is an open standard for communication between editors and AI coding agents — think LSP but for AI agents. Any agent that supports ACP can be added as a custom provider.

ACP agents communicate over JSON-RPC 2.0 on stdio. the core spawns the agent process and talks to it through stdin/stdout.

Bundled ACP providers: `cursor`, `kimi`, `kiro`, `trae`, `copilot`,
`antigravity`, and `opencode-acp` (`opencode acp`). The `opencode`
provider id stays on the serve driver; `opencode-acp` is the opt-in
ACP alternative over the same binary. It accepts per-session
`mcpServers` on `session/new`/`session/load`, which serve cannot, so
the injected per-session MCP tools reach it. `opencode acp` 1.19.6 is
proven real: initialize, `session/new` with model/mode
`configOptions`, prompt with codeword recall across turns, usage in
the prompt result, `loadSession`, and sessionCapabilities
fork/close/resume. Other ACP agents are configured explicitly with
`extends: "acp"` as shown below.

### Adding a generic ACP provider

Set `extends: "acp"` and provide a `command`:

```json
{
  "agents": {
    "providers": {
      "my-agent": {
        "extends": "acp",
        "label": "My Agent",
        "command": ["my-agent-binary", "--acp"],
        "env": {
          "MY_API_KEY": "..."
        }
      }
    }
  }
}
```

Required fields for ACP providers:

- `extends: "acp"`
- `label`
- `command` — the command to spawn the agent process (must support ACP over stdio)

Core tools such as subagent creation come from the shared internal tool catalog. ACP providers receive those tools through the MCP fallback by default because ACP exposes `mcpServers`, not the core's native tool catalog. Some ACP adapters cannot create sessions when `mcpServers` is non-empty. Disable injected MCP for those providers with `options.supportsMcpServers: false` (the boolean; `"false"`/`0` diagnose and do not register):

```json
{
  "agents": {
    "providers": {
      "my-agent": {
        "extends": "acp",
        "label": "My Agent",
        "command": ["my-agent", "acp"],
        "options": {
          "supportsMcpServers": false
        }
      }
    }
  }
}
```

The core advertises `fs.readTextFile: false`, `fs.writeTextFile: false`,
and `terminal: false` in `initialize`: it implements no `fs/*` or
`terminal/*` callbacks, so ACP agents execute filesystem and terminal
operations in their own environment. The agent's `initialize` result
must report `protocolVersion` as exactly the integer `1`; a missing,
wrong-typed, or unsupported version refuses the session. Per-session
`mcpServers` over `http`/`sse` additionally require the agent to
advertise `agentCapabilities.mcpCapabilities.http`/`.sse` there
(stdio needs no advertisement); an unadvertised transport rejects at
session creation/resume naming the server (see the capability matrix
notes in [providers.md](providers.md)). A `clientCapabilities` provider
option is accepted in config for compatibility but does not change
what the core advertises:

```json
{
  "agents": {
    "providers": {
      "container-agent": {
        "extends": "acp",
        "label": "Container Agent",
        "command": ["container-agent", "acp"],
        "options": {
          "clientCapabilities": {
            "fs": {
              "readTextFile": false,
              "writeTextFile": false
            },
            "terminal": false
          }
        }
      }
    }
  }
}
```

When an agent runs in a container or remote environment that manages its own
terminal, set `terminal: false` to keep command execution inside the agent
container. Setting `fs.readTextFile: true` in that option does not delegate
filesystem operations to the core today.

### Generic ACP diagnostics

the core diagnostics for `extends: "acp"` providers report the configured command, resolved launcher binary, version output, ACP `initialize`, ACP `session/new`, model count, modes, and final status.

For package-runner commands such as `npx -y @google/gemini-cli --acp`, the version probe keeps the package spec and runs `npx -y @google/gemini-cli --version`. This diagnoses the actual agent package instead of only proving that `npx` exists.

ACP probes use short timeouts and browser-suppression environment variables so agents that enter an auth/browser flow fail as a diagnostic error instead of hanging the provider screen.

### Example: Google Gemini CLI

[Gemini CLI](https://github.com/google-gemini/gemini-cli) supports ACP via the `--acp` flag.

1. Install: `npm install -g @google/gemini-cli` or see [Gemini CLI docs](https://github.com/google-gemini/gemini-cli)
2. Authenticate with Google (Gemini CLI handles its own auth)
3. Add to config.json:

```json
{
  "agents": {
    "providers": {
      "gemini": {
        "extends": "acp",
        "label": "Google Gemini",
        "command": ["gemini", "--acp"]
      }
    }
  }
}
```

Ref: [Gemini CLI ACP mode docs](https://github.com/google-gemini/gemini-cli/blob/main/docs/cli/acp-mode.md)

### How ACP providers work

When you launch an agent with an ACP provider:

1. the core spawns the process using the configured `command`
2. Sends an `initialize` JSON-RPC request over stdin
3. The agent responds with its capabilities, available modes, and models
4. the core creates a session and sends prompts through the ACP protocol
5. The agent streams responses, tool calls, and permission requests back over stdout

Every ACP provider exposes an **Auto Accept** toggle. Enable it per session to let the core approve
ACP permission requests without surfacing each prompt. If the provider sends no allow option,
the core leaves the request for you to answer. Unattended agents enable Auto Accept unless you
explicitly disable it.

Models and modes come from the `configOptions` the agent advertises on
`session/new`/`session/load` (model/mode selects with current values);
requested model/mode/thinking and later `set_model`/`set_mode` apply
through `session/set_config_option` only when the agent advertises
that select and declares the requested value, and the response must
report the requested value as current — an unadvertised select, an
undeclared value, an empty response, or a different reported current
value fails explicitly instead of stamping a selection the agent did
not apply. Clearing the model returns to the configured catalog
default (applied at create/resume with no model too) or, with no
configured models, the agent default learned on `session/new`; when
neither default is known a live clear refuses rather than stamping
`null` over the model still running.
Before any session has advertised options, the catalog is a synthetic
single default model (`<provider>-default`, `incomplete: true`) and
no modes (`modes: []`, no `defaultModeId`): the mode set is unknown
until the agent advertises it, and a synthetic `default` mode would
block the agent's real modes at catalog validation. A requested
`modeId` therefore passes catalog validation pre-spawn and is checked
against the advertised values when the session is created (and on
`set_mode`); an id the agent does not advertise — including a legacy
record carrying the old synthetic `default` — fails explicitly
instead of running on the agent's default under a stamped fiction.
The synthetic model entry is selectable and means "the agent's own
default model": choosing it at create means no model override, and
via `set_model` it is a clear back to that default; it is never sent
to the agent (which would reject the unknown value). Pi's synthetic
`pi-default` entry (no configured models) behaves the same way,
except a live Pi clear refuses when a model is applied: Pi RPC has
no clear shape and its own default id is unknown. The same
launch/live split applies to bare model ids in `models` (the
custom-provider default is often bare, e.g. `xxx`): Pi and
OpenCode both accept a bare id at create/resume — Pi resolves
`--model` itself, OpenCode resolves the bare id against the
serve providers and fails create/resume/`set_model`/turn when
no serve provider offers it — while a live Pi `set_model` to a
different bare id rejects, because its RPC needs
`provider/model`; start or resume a session with the bare id
instead. Malformed ids (empty, or a `/` with an empty side)
reject on both drivers at create/resume and on `set_model`. With configured
`models` the catalog is exactly those models and no synthetic entry
exists, but it stays `incomplete: true` with no modes until a
session advertises them; only then is it complete. An
`additionalModels`-only entry stays `incomplete: true` even after
modes are known: additions over the empty built-in base are not
the agent's complete model list. `defaultModeId` is only the
mode select's reported current value; an advertised select with
no current value publishes no default, never its first entry. If you want to override the model list (e.g., to curate which models appear in the UI), use the `models` field:

```json
{
  "agents": {
    "providers": {
      "my-agent": {
        "extends": "acp",
        "label": "My Agent",
        "command": ["my-agent", "--acp"],
        "models": [
          { "id": "fast-model", "label": "Fast", "isDefault": true },
          { "id": "smart-model", "label": "Smart" }
        ]
      }
    }
  }
}
```

Profile models (defined in config.json) completely replace runtime-discovered models when present, including each model's `description` and `thinkingOptions` (the `isDefault` thinking option becomes the catalog `defaultThinkingOptionId`). Modes still come from the agent's advertised options once a session has run.

If you want to keep runtime-discovered models and add or relabel a few entries, use `additionalModels` instead.

Example: add an experimental model while keeping every model the provider discovers at runtime:

```json
{
  "agents": {
    "providers": {
      "my-agent": {
        "extends": "acp",
        "label": "My Agent",
        "command": ["my-agent", "--acp"],
        "additionalModels": [
          { "id": "experimental-model", "label": "Experimental", "isDefault": true }
        ]
      }
    }
  }
}
```

Example: relabel a discovered model without replacing the full list:

```json
{
  "agents": {
    "providers": {
      "my-agent": {
        "extends": "acp",
        "label": "My Agent",
        "command": ["my-agent", "--acp"],
        "additionalModels": [{ "id": "provider/model-id", "label": "My Preferred Label" }]
      }
    }
  }
}
```

When an `additionalModels` entry has the same `id` as a discovered model, it updates that model in place.

---

## Provider override reference

Every entry under `agents.providers` accepts these fields:

| Field              | Type                      | Required          | Description                                                        |
| ------------------ | ------------------------- | ----------------- | ------------------------------------------------------------------ |
| `extends`          | `string`                  | Yes (custom only) | Built-in provider ID to inherit from, or `"acp"`                   |
| `label`            | `string`                  | No                | Display name (falls back to the provider id)                       |
| `description`      | `string`                  | No                | Short description shown in the UI                                  |
| `command`          | `string[]` or `string`    | Yes (ACP only)    | Command to spawn the agent process                                 |
| `args`             | `string[]`                | No                | Extra args appended to the provider command                        |
| `agentsTools`      | `object`                  | No                | Core-tool policy for this provider (`enabled`, `disabledTools`); legacy alias `paseoTools` is accepted on read and written back as `agentsTools` |
| `env`              | `Record<string, string>`  | No                | Environment variables to set for the agent process                 |
| `envPassThrough`   | `string[]`                | No                | Daemon-environment variable names passed to this provider's child only (see below) |
| `options`          | `Record<string, unknown>` | No                | Provider-specific options such as `supportsMcpServers: false`      |
| `models`           | `ProviderProfileModel[]`  | No                | Static model list (overrides runtime discovery)                    |
| `additionalModels` | `ProviderProfileModel[]`  | No                | Static model additions (merged with runtime discovery or `models`) |
| `disallowedTools`  | `string[]`                | No                | Claude-only: tool names to disable (e.g. `["WebSearch"]`), folded into `options.disallowedTools` (an explicit `options.disallowedTools` wins). A Codex/OpenCode profile carrying it fails provider-option validation as an unknown key, and a profile on a driver that consumes no options (Pi/ACP/mock/Muse) fails it as an unsupported key |
| `enabled`          | `boolean`                 | No                | Set to `false` to hide the provider (default: `true`)              |
| `order`            | `number`                  | No                | Sort order in the provider list                                    |

### Model definition

Each entry in the `models` array:

| Field             | Type               | Required | Description                           |
| ----------------- | ------------------ | -------- | ------------------------------------- |
| `id`              | `string`           | Yes      | Model identifier sent to the provider |
| `label`           | `string`           | No       | Display name in the UI (falls back to `id`) |
| `description`     | `string`           | No       | Short description                     |
| `isDefault`       | `boolean`          | No       | Mark as the default model selection   |
| `thinkingOptions` | `ThinkingOption[]` | No       | Available thinking/reasoning levels; when declared, a selected `thinkingOptionId` must be one of these ids (creation and switch dispatch reject others), and the base driver must support thinking delivery (`supportsThinkingOption`, providers.md) — declaring options on an unsupported base does not make them deliverable |

### Thinking option

| Field         | Type      | Required | Description                         |
| ------------- | --------- | -------- | ----------------------------------- |
| `id`          | `string`  | Yes      | Thinking option identifier          |
| `label`       | `string`  | No       | Display name (falls back to `id`)   |
| `description` | `string`  | No       | Short description                   |
| `isDefault`   | `boolean` | No       | Mark as the default thinking option |

### Claude settings.json model discovery

The built-in `claude` provider appends concrete model IDs from `~/.claude/settings.json` to its first-party Claude model list. the core reads the top-level `model` field and these `env` keys: `ANTHROPIC_MODEL`, `ANTHROPIC_SMALL_FAST_MODEL`, `ANTHROPIC_DEFAULT_FABLE_MODEL`, `ANTHROPIC_DEFAULT_OPUS_MODEL`, `ANTHROPIC_DEFAULT_SONNET_MODEL`, and `ANTHROPIC_DEFAULT_HAIKU_MODEL`.

This lets users who already configured Claude Code for Bedrock, OpenRouter, ollama, Z.AI, or another Anthropic-compatible gateway select the exact model ID in the core. Explicit model IDs are passed unchanged to Claude Code, even when the same string is a compatibility alias for a built-in model. When `agents.providers.claude.models` is set it **replaces** both the hardcoded first-party Claude list and any settings.json-discovered entries; use `agents.providers.claude.additionalModels` to keep the first-party list and append curated entries on top. Catalog completeness follows one rule for every provider: the static first-party list (plus settings discovery, for Claude) reports `incomplete: true`; only explicit `models` reports `incomplete: false`, and `additionalModels` over a static or empty base stays incomplete — including Pi, OpenCode, and ACP, whose built-in model lists are empty, so an `additionalModels`-only entry is a non-empty list that is still not the complete catalog. ACP additionally stays incomplete until a session advertises its modes. The mock catalog is fixed in-process and reports `incomplete: false`.

the core's effort selector does not inherit `effortLevel` from Claude's settings.json. Select an effort in the core to choose a specific value. A missing, malformed, or oversized (over 1 MiB) settings file contributes no entries, and discovery applies to the built-in `claude` provider only — a custom provider extending `claude` does not inherit it.

### Gotcha: `extends: "claude"` with third-party endpoints

When a custom provider extends `"claude"` but points `ANTHROPIC_BASE_URL` at a non-Anthropic API (Z.AI, Alibaba/Qwen, proxies), the Claude Agent SDK may try to use Anthropic-only server-side tools like `WebSearch`. Third-party APIs don't support these tools, causing errors.

Use `disallowedTools` to disable unsupported tools:

```json
{
  "agents": {
    "providers": {
      "my-proxy": {
        "extends": "claude",
        "label": "My Proxy",
        "env": {
          "ANTHROPIC_BASE_URL": "https://my-proxy.example.com/v1"
        },
        "disallowedTools": ["WebSearch"]
      }
    }
  }
}
```

### Valid `extends` values

Built-in providers: `claude`, `codex`, `copilot`, `antigravity`, `opencode`, `pi`, `muse`, `cursor`, `kimi`, `kiro`, `trae`, `opencode-acp`, `mock`. Extending a built-in ACP provider (`copilot`, `antigravity`, `cursor`, `kimi`, `kiro`, `trae`, `opencode-acp`) keeps the ACP driver; a `command` with arguments replaces the built-in ACP argv, a binary-only `command` keeps the built-in ACP arguments.

Special value: `acp` — creates a generic ACP provider (requires `command`)

`omp` is not a valid `extends` value in this build yet (see above): it produces a listing `error`, as do an invalid provider id, an unknown `extends`, `extends: "acp"` without a `command`, an empty `command` (`""`, `[]`, `[""]`), and a field the base has no consumer for (above). An empty-`command` override on a built-in unregisters the built-in: the listing entry carries the error with `available: false` / `runnable: false`, `provider doctor <id>` reports `broken-config`, and `create`/`run` for that id refuse instead of running the default binary behind the error.

### Full example

A config.json with multiple custom providers:

```json
{
  "version": 1,
  "agents": {
    "providers": {
      "copilot": { "enabled": false },

      "zai": {
        "extends": "claude",
        "label": "ZAI",
        "env": {
          "ANTHROPIC_AUTH_TOKEN": "<zai-api-key>",
          "ANTHROPIC_BASE_URL": "https://api.z.ai/api/anthropic",
          "API_TIMEOUT_MS": "3000000"
        },
        "disallowedTools": ["WebSearch"],
        "models": [
          { "id": "glm-4.5-air", "label": "GLM 4.5 Air" },
          { "id": "glm-5-turbo", "label": "GLM 5 Turbo", "isDefault": true },
          { "id": "glm-5.1", "label": "GLM 5.1" }
        ]
      },

      "qwen": {
        "extends": "claude",
        "label": "Qwen (Alibaba)",
        "env": {
          "ANTHROPIC_AUTH_TOKEN": "sk-sp-<coding-plan-key>",
          "ANTHROPIC_BASE_URL": "https://coding-intl.dashscope.aliyuncs.com/apps/anthropic"
        },
        "disallowedTools": ["WebSearch"],
        "models": [
          { "id": "qwen3.5-plus", "label": "Qwen 3.5 Plus", "isDefault": true },
          { "id": "qwen3-coder-next", "label": "Qwen 3 Coder Next" }
        ]
      },

      "gemini": {
        "extends": "acp",
        "label": "Google Gemini",
        "command": ["gemini", "--acp"]
      }
    }
  }
}
```
