# syntax=docker/dockerfile:1

FROM rust:1.100.0-trixie AS build

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        cmake \
        git \
        libssl-dev \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY worker/Cargo.toml worker/Cargo.lock ./
COPY worker/src ./src
COPY worker/migrations ./migrations
RUN cargo build --locked --release

FROM debian:trixie-slim AS runtime

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates \
        libssl3t64 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 stremio \
    && useradd --system --uid 10001 --gid stremio \
        --home-dir /var/lib/stremio-worker --create-home --shell /usr/sbin/nologin stremio

COPY --from=build /build/target/release/stremio-worker /usr/local/bin/stremio-worker

ENV STREMIO_WORKER_STATE_DIR=/var/lib/stremio-worker

VOLUME ["/var/lib/stremio-worker"]
USER 10001:10001

ENTRYPOINT ["stremio-worker"]
