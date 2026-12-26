# Security

agents-core is a headless Rust core for monitoring and controlling local AI coding agents. The daemon runs on your machine and manages your coding agents. Clients (a CLI, or any UI built on the core) connect to the daemon to monitor and control those agents. This codebase is derived from Paseo (see `LICENSE`/`NOTICE`); where this file describes behavior, it describes this Rust daemon.

Your code never leaves your machine unless you configure a remote path. The core is local-first and connects directly to your development environment.

## Architecture

The daemon can run anywhere you want to execute agents: your laptop, a Mac Mini, a VPS, or a Docker container. The daemon listens for connections and manages agent lifecycles.

Clients connect to the daemon over WebSocket:

- **Direct connection** — The daemon listens on a network address and clients connect directly. This is the implemented transport.
- **Relay connection** — The design below is the target contract from the upstream project. The relay itself is not implemented in this repo yet (see `docs/architecture.md` known gaps); connected-host links between daemons are implemented, but there is no hosted relay to connect through.

## Relay threat model (design contract, not yet implemented)

The relay is designed to be untrusted. In that design, all traffic between your phone and daemon is end-to-end encrypted: the relay server cannot read your messages, see your code, or modify traffic without detection, and even a compromised relay leaves your data protected. None of this runs today; the steps below are the contract a port must meet.

### How it works

1. The daemon generates a persistent Curve25519 keypair on first run and stores it at `$AGENTS_CORE_HOME/daemon-keypair.json` with mode `0600`
2. The pairing URL (rendered as a QR code or opened directly) would carry the daemon's public key in its URL fragment (`https://<app-host>/#offer=...`). Fragments are not sent to the web server, so the app host never sees the key. There is no hosted app or relay yet — hosting is an owner decision still to make, and the upstream `app.paseo.sh` is not inherited as a default.
3. When the phone connects via the relay, it generates fresh ephemeral keys and sends an `e2ee_hello` message. The daemon will not process any application messages until this handshake completes.
4. Updated peers run a Noise `NK` handshake (`Noise_NK_25519_ChaChaPoly_SHA256`) keyed to the daemon's static key: the `e2ee_hello` carries the first Noise message and the daemon's `e2ee_ready` carries the second. Every later frame is a counter-nonced ChaCha20-Poly1305 record. When either side predates this, the session falls back to the legacy construction: a Curve25519 ECDH shared key with XSalsa20-Poly1305 (NaCl `box`) and a random `[24-byte nonce][ciphertext]` bundle. Both modes negotiate `binaryCiphertext`: negotiated application text is carried as a base64 WebSocket text frame, while application binary is carried as a raw WebSocket binary frame. A peer that does not negotiate the capability uses base64 text frames for both kinds. [docs/relay-endpoint-security.md](docs/relay-endpoint-security.md) has the exact mapping.

The WebSocket opcode is preserved end to end after negotiation; the receiver never guesses whether authenticated plaintext is text or binary from its byte contents. The plaintext handshake remains WebSocket text and contains only public keys and capability declarations.

The relay sees only: IP addresses, timing, message sizes, session IDs, and the plaintext `e2ee_hello` / `e2ee_ready` handshake frames (which contain only public keys). It cannot read message contents, forge messages, or derive encryption keys from observing the handshake.

### Why the relay can't attack you

The daemon requires a valid cryptographic handshake before processing any commands. A compromised relay cannot:

- **Impersonate the daemon to your phone** — Without the daemon's secret key, it cannot derive the shared key, so any traffic it injects fails authenticated decryption on the phone
- **Open a session without pairing** — The daemon's public key is carried only in the pairing offer and is never sent to the relay. With a daemon password configured, the daemon also rejects any relay client that does not send the right password inside the encrypted channel.
- **Read your traffic** — After the handshake every message is encrypted: ChaCha20-Poly1305 in protected mode, XSalsa20-Poly1305 (NaCl box) in legacy mode
- **Forge messages** — Both constructions are authenticated encryption; a tampered message is rejected in either mode
- **Replay old messages** — In protected mode the daemon contributes a fresh ephemeral key to every session and every record carries a strictly increasing counter, so a recorded session cannot be replayed into a new one and a duplicated, reordered, or reflected record closes the session. Legacy mode has neither property: it uses random nonces, and a daemon configured to admit legacy clients accepts a recorded legacy transcript (hello, credentials, commands) as a new session. Protected mode is required by default (`daemon.relay.requireProtectedSecurity: true`); set it to `false` only if you still need to connect with an older client.

### Trust model

The QR code or pairing link is the trust anchor. It contains the daemon's public key, which is required to establish the encrypted connection. Treat it like a password — don't share it publicly.

When a daemon password is configured, relay clients send it in the encrypted `hello` message, so the relay never sees it. The daemon rejects a relay client that sends a wrong password or none, so a leaked pairing link alone does not grant access to a password-protected daemon.

The app binds each saved host to one daemon key. If you open a pairing link for a saved host with a different key, the app shows a "Host identity changed" warning. The warning displays both the saved key fingerprint and the new one.

If you cancel, the app leaves your saved host unchanged. If you replace the host identity, the app removes all relay connections to the old key and clears the saved password. The app never sends a password saved for one daemon to another.

You would see this warning once after you reset the daemon identity on a host. If you did not reset that host, cancel the prompt. Someone could be trying to impersonate your host.

## Local daemon trust boundary

By default, the daemon binds to `127.0.0.1` and **authentication is required**: a client is admitted only by presenting the per-run local credential, a paired credential, or the daemon password in `hello` (see `docs/permissions.md`). No session data is sent before admission, and pre-admission RPCs are rejected. `--unsafe-disable-auth` is an explicit opt-in that admits loopback peers as owner with no credential; it is refused on non-loopback binds, and the bound address itself is checked after bind, so a hostname that merely looks loopback (for example `foo.localhost` resolving off-loopback) cannot bypass that refusal.

Non-loopback binds fail closed unless auth is enabled *and* a password is configured or a live paired credential exists. Direct WebSocket is plaintext: credentials and agent traffic are not encrypted on that socket, so put non-loopback binds behind TLS or a tunnel.

The optional shared-secret password is set via `AGENTS_CORE_PASSWORD` (legacy `PASEO_PASSWORD`, then `AGENTS_DAEMON_PASSWORD`; or `--password-env`); the env value itself is not persisted. A password set through the daemon is stored bcrypt-hashed in `daemon-auth.json`. WebSocket clients send the password in `hello`. Direct connections also accept a bearer header or WebSocket bearer subprotocol for older clients; the value is tried at hello as local credential, then credential token, then password. There is no HTTP surface in this daemon: no health endpoint, no file download, no MCP-over-HTTP.

The daemon writes a new `$AGENTS_CORE_HOME/local-credential` on every run with mode `0600` and removes it on shutdown. A same-user process can read this credential, so the password protects against network clients and other OS users, not processes running as the daemon user. Protect `$AGENTS_CORE_HOME` accordingly.

Connected clients act with the permissions of their principal (see `docs/permissions.md`); there is no general file API in the Rust daemon, so no RPC reads or writes arbitrary paths on a client's behalf. Coding agents, plugins, and workspace scripts run as the daemon user and can read `$AGENTS_CORE_HOME` directly — treat agent/script execution as daemon-user code execution. Daemon secret files (`local-credential`, `daemon-auth.json`, host registry and plugin settings) are written mode `0600`.

If you expose the daemon beyond loopback, such as by binding to `0.0.0.0`, forwarding it through a tunnel or reverse proxy, or publishing it from a Docker container, you are responsible for restricting and securing that access. Setting a password is strongly recommended in that case.

In Docker, the image runs the daemon and agents as a non-root user by
default and refuses to start on a non-loopback bind without a password.
Mounted workspaces and credentials are still fully available to anything
the agents run inside the container.

For remote access, use a tunnel or TLS-terminating proxy in front of the
direct connection, or a connected-host link to another daemon. The relay
described above is not implemented yet.

Host header validation and CORS origin checks are defense-in-depth controls for localhost exposure. They help block DNS rebinding and browser-based attacks, but they do not replace network isolation.

## DNS rebinding protection

CORS is not a complete security boundary. It controls which browser origins can make requests, but does not prevent a malicious website from resolving its domain to your local machine (DNS rebinding).

The daemon validates the `Host` header on every WebSocket upgrade against an allowlist (Vite-style semantics). By default, only `localhost`, `*.localhost`, and any literal IP address (IPv4 or IPv6) are accepted. Additional hostnames can be configured via `daemon.hostnames` in `config.json` (legacy alias `allowedHosts`) or the `AGENTS_CORE_HOSTNAMES` env var (legacy alias `PASEO_HOSTNAMES`) (comma-separated; entries beginning with `.` match a domain and its subdomains; the value `true` disables the Host allowlist entirely). Requests with unrecognized hosts are rejected with `403 Host not allowed` before credentials are read. The merged pattern list is capped at 256 entries of at most 253 bytes each (entries past the cap or longer than a DNS name are dropped), so the per-handshake check stays bounded. The policy is a startup snapshot; changing it requires a restart.

The `Origin` header is checked whenever a browser sends one and either auth is disabled or an origin allowlist is configured (`daemon.cors.allowedOrigins` in `config.json`, or `AGENTS_CORE_CORS_ORIGINS` comma-separated (legacy alias `PASEO_CORS_ORIGINS`)). Loopback origins (`localhost`, `*.localhost`, loopback IP literals) and exactly-listed origins are accepted (the merged origin allowlist is likewise capped at 256 entries); anything else, including `Origin: null`, is rejected with `403 Origin not allowed`. This matters most in `--unsafe-disable-auth` mode: the Host allowlist accepts IP literals by design, so without the Origin check any website could open `ws://127.0.0.1:6767` and receive an owner session. `hostnames: true` disables only the Host check, never the Origin check. Clients that send no `Origin` (CLI, native apps) are unaffected.

## HTML file preview

There is no UI in this repo, so HTML preview sandboxing is the UI
consumer's responsibility, not the core's. A UI that renders
agent-written HTML must treat it as hostile markup and contain it
accordingly.

## Agent authentication

The core wraps agent CLIs (Claude Code, Codex, OpenCode, Pi, ACP agents); each provider handles its own login. Provider API keys still pass through the core when you configure them that way: known provider key variables in the daemon's environment (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, and the rest of `PROVIDER_API_KEY_ENV_KEYS`) are inherited by provider children, a custom secret-looking name in the daemon's environment reaches one provider only through its `envPassThrough` list, and an explicit `agents.providers.<id>.env` entry is stored as written in `<home>/config.json` — the core writes that file mode `0600`, and the `daemon.config.get`/`update` views redact env values — and set on that provider's child. See [docs/custom-providers.md](docs/custom-providers.md) for the `env`/`envPassThrough` split. Daemon/operator secrets (the daemon password, forge tokens) are not inherited by provider children and are refused in `envPassThrough`; known provider keys are likewise not inherited by non-provider children (plugins, workspace scripts, git/forge CLIs). Agents run in your user context with your existing credentials, and can read `$AGENTS_CORE_HOME` directly (above), so a key in `config.json` is readable by any agent or script the daemon runs.

## Forge host trust

The core only talks to a forge host that is either a known cloud host or one the forge CLI is already authenticated to. It never probes or routes credentials to an unauthenticated, remote-derived host.

## Reporting vulnerabilities

If you discover a security vulnerability, please report it privately to the repository maintainers. Do not open a public issue.
