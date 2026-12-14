# Headless Rust core image: agents CLI + WebSocket daemon + MCP server.
# No UI. Daemon auth is required: the daemon refuses a non-loopback bind
# without AGENTS_CORE_PASSWORD (or a paired credential in the home volume).

# Pinned to the CI/.tool-versions toolchain so image builds do
# not drift with the latest stable.
FROM rust:1.100.1-slim-bookworm AS build
WORKDIR /src
RUN apt-get update \
 && apt-get install -y --no-install-recommends pkg-config \
 && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked -p agents-cli -p agents-daemon -p agents-mcp \
 && strip target/release/agents target/release/agents-daemon target/release/agents-mcp

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates git \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --home-dir /data agents \
 && mkdir -p /data && chown agents:agents /data
COPY --from=build /src/target/release/agents /usr/local/bin/agents
COPY --from=build /src/target/release/agents-daemon /usr/local/bin/agents-daemon
COPY --from=build /src/target/release/agents-mcp /usr/local/bin/agents-mcp
# Apache-2.0 attribution travels with the binaries.
COPY LICENSE NOTICE /usr/local/share/doc/agents-core/
USER agents
ENV AGENTS_CORE_HOME=/data
VOLUME ["/data"]
EXPOSE 6767
HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
  CMD bash -c 'exec 3<>/dev/tcp/127.0.0.1/6767' || exit 1
ENTRYPOINT ["agents-daemon"]
CMD ["--host", "0.0.0.0", "--port", "6767", "--home", "/data"]
