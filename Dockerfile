# syntax=docker/dockerfile:1

ARG ACP_STAGE=source
ARG TARGETARCH
ARG RAGENTS_VERSION=latest
ARG RAGENTS_CHAT_VERSION=latest

# ---------------------------------------------------------------------------
# Stage 1a: Pre-staged binaries & offline WASM registries (used by CI / fast builds)
# ---------------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM docker.io/library/debian:trixie-slim AS acp-prebuilt
ARG TARGETARCH
COPY .docker-stage/bin/${TARGETARCH} /stage/bin
COPY .docker-stage/registry /stage/registry

# ---------------------------------------------------------------------------
# Stage 1b: Standalone build from source (`docker build .`)
# ---------------------------------------------------------------------------
FROM docker.io/library/rust:latest AS acp-source
ARG TARGETARCH
ARG RAGENTS_VERSION
ARG RAGENTS_CHAT_VERSION

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake pkg-config python3 ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs line-limits.toml ./
COPY src ./src
COPY scripts/stage-docker-assets.py /tmp/stage-docker-assets.py

RUN ARCH="${TARGETARCH:-$(uname -m)}" \
    && cargo build --release --no-default-features --bin ragents-acp \
    && mkdir -p /stage/bin \
    && cp target/release/ragents-acp /stage/bin/ragents-acp \
    && python3 /tmp/stage-docker-assets.py \
         --arch "${ARCH}" \
         --out /tmp/fetched \
         --ragents-tag "${RAGENTS_VERSION}" \
         --ragents-chat-tag "${RAGENTS_CHAT_VERSION}" \
    && cp /tmp/fetched/bin/*/* /stage/bin/ \
    && cp -r /tmp/fetched/registry /stage/registry \
    && chmod 0755 /stage/bin/*

FROM acp-${ACP_STAGE} AS selected-assets

# ---------------------------------------------------------------------------
# Stage 2: Minimal Debian runtime containing full ragents suite + ragents-acp
# ---------------------------------------------------------------------------
FROM docker.io/library/debian:trixie-slim

LABEL org.opencontainers.image.title="ragents-acp-suite" \
      org.opencontainers.image.description="All-in-one Debian container for ragents (apiserver, daemon, worker, chat) and ragents-acp v1 gateway" \
      org.opencontainers.image.source="https://github.com/rikaaa0928/ragents-acp" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update && apt-get install -y --no-install-recommends \
    bubblewrap ca-certificates curl wget git jq ripgrep fd-find procps \
    lsof sqlite3 openssh-client unzip zip tar gzip xz-utils \
    python3 python3-venv python-is-python3 \
    && ln -sf /usr/bin/fdfind /usr/local/bin/fd \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /uvx /usr/local/bin/

COPY --from=selected-assets /stage/bin/ragents /usr/local/bin/ragents
COPY --from=selected-assets /stage/bin/ragents-core-worker /usr/local/bin/ragents-core-worker
COPY --from=selected-assets /stage/bin/ragents-chat /usr/local/bin/ragents-chat
COPY --from=selected-assets /stage/bin/ragents-acp /usr/local/bin/ragents-acp
COPY --from=selected-assets /stage/registry /opt/ragents/registry

COPY docker/apiserver.toml /etc/ragents-defaults/apiserver.toml
COPY docker/daemon.toml /etc/ragents-defaults/daemon.toml
COPY docker/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

RUN chmod 0755 /usr/local/bin/ragents /usr/local/bin/ragents-core-worker /usr/local/bin/ragents-chat /usr/local/bin/ragents-acp /usr/local/bin/docker-entrypoint.sh \
    && git config --system --add safe.directory '*' \
    && mkdir -p /etc/ragents /var/lib/ragents/apiserver /var/lib/ragents/chatroom /var/lib/ragents/extensions /var/lib/ragents/workspaces /tmp/ragents/daemon-tmp /workspace

ENV RAGENTS_APISERVER_BIND=0.0.0.0:8080 \
    RAGENTS_DB=/var/lib/ragents/apiserver/apiserver.sqlite3 \
    RAGENTS_CHAT_LISTEN=0.0.0.0:8090 \
    RAGENTS_CHAT_DB=/var/lib/ragents/chatroom/chatroom.sqlite \
    RAGENTS_ACP_LISTEN=0.0.0.0:8787 \
    RAGENTS_ACP_PATH=/acp \
    RAGENTS_WORKER_BIN=/usr/local/bin/ragents-core-worker \
    RAGENTS_EXTENSIONS_DIR=/var/lib/ragents/extensions

WORKDIR /workspace

EXPOSE 8080 8090 8787

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD pgrep -f "ragents-acp stdio" >/dev/null || curl -sf "http://127.0.0.1:${RAGENTS_ACP_LISTEN##*:}/health" >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["serve"]
