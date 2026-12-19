FROM rust:1-bookworm

ARG TARGETARCH
ARG NODE_VERSION=24.11.0

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    curl \
    git \
    jq \
    libsqlite3-dev \
    pkg-config \
    python3 \
    ruby-full \
    sqlite3 \
    xz-utils \
    && rm -rf /var/lib/apt/lists/*

# Install Node.js 24 (multi-arch: amd64 / arm64) for native node:sqlite + napi-rs tests
RUN set -eux; \
    arch="${TARGETARCH:-$(dpkg --print-architecture)}"; \
    case "$arch" in \
      amd64|x86_64) node_arch="x64" ;; \
      arm64|aarch64) node_arch="arm64" ;; \
      *) echo "Unsupported arch: $arch" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-${node_arch}.tar.xz" \
      | tar -xJ -C /usr/local --strip-components=1; \
    node -v && npm -v

RUN rustup component add clippy rustfmt

RUN gem install sqlite3 minitest webrick ffi --no-document
