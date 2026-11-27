# syntax=docker/dockerfile:1

FROM rust:1.99.1-trixie AS build

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        git \
        libssl-dev \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release --bin stremio-runtime

FROM debian:trixie-slim AS runtime

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        libssl3t64 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 stremio \
    && useradd --system --uid 10001 --gid stremio \
        --home-dir /var/lib/stremio --create-home --shell /usr/sbin/nologin stremio

COPY --from=build /build/target/release/stremio-runtime /usr/local/bin/stremio-runtime

ENV APP_PATH=/var/lib/stremio \
    STREMIO_SERVICE_PORT=11470 \
    STREMIO_FFMPEG_PATH=/usr/bin/ffmpeg \
    STREMIO_FFPROBE_PATH=/usr/bin/ffprobe

VOLUME ["/var/lib/stremio"]
EXPOSE 11470/tcp
USER 10001:10001

ENTRYPOINT ["stremio-runtime"]
CMD ["--multi-user"]
