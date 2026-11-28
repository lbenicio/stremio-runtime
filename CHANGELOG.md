# Changelog

All notable changes to this project are documented here.

This changelog follows [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/)
and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-11-28

### Added

- A continuous `stremio-worker` crawler for all Cinemeta Popular pages and optional TMDB Popular
  and daily/weekly Trending rankings, with PostgreSQL persistence.
- Ranked torrent prefetch: the worker searches for hashes, fetches and verifies torrent metainfo
  directly from providers or the BitTorrent swarm, then stores it in PostgreSQL. The runtime
  checks Redis and then PostgreSQL for cached metainfo before DHT resolution; no separate torrent
  service is needed.
- The worker and runtime share a Redis hot cache for verified torrent info dictionaries, backed by
  PostgreSQL as the persistent source of truth.
- A multi-stage Docker image and Compose setup for the multi-user runtime, with FFmpeg and
  FFprobe included and the service running as a non-root user.
- Raspberry Pi 4 V4L2 H.264 acceleration discovery and transcoding through the
  `rpi4-v4l2m2m` profile. The profile uses hardware H.264 decode/encode when available,
  with converted output capped at 1080p30.
- Docker Compose and Kubernetes guidance for passing the Pi codec devices into the server.

### Fixed

- Route self-hosted media URLs through the runtime's internal HTTP address during HLS
  probing and conversion, avoiding failed callbacks through an unreachable external ingress.
- Treat temporary FFprobe source failures as retryable HTTP 503 responses with `Retry-After`,
  instead of reporting torrent streams waiting for pieces as internal server errors.

## [0.2.0] - 2026-11-12

### Added

- Stremio Web HLSv2 media probing and on-demand playback, including seeking, video and
  audio renditions, subtitles, and H.264/AAC conversion.
- Bounded asynchronous MP4 and Matroska media probing and sample timing reads.
- Standalone runtime release packaging for Windows, Linux, and macOS on x64 and ARM64,
  with bundled FFmpeg/FFprobe tools and release validation.

### Changed

- Ported transactional cache settings and safer streaming response headers.
- Updated the torrent engine and kept long proxy media responses alive.
- Improved native release build prerequisites, FFmpeg 9 capability handling, packaged
  version checks, macOS deployment validation, and Linux CI bundle metadata.

## [0.1.0] - 2026-04-30

### Added

- Rust implementation of the Stremio streaming service contract, including torrent
  streaming, file selection, stream ownership, cache management, and multi-user mode.
- Downloader API support and a local-files add-on for indexing and streaming local media.
- HTTP proxying with redirects and playlist rewriting, subtitle proxy routes, and the
  OpenSubtitles hash endpoint.
- Media probing, randomized port selection, and Stremio-compatible runtime announcements.

### Fixed

- Improved torrent startup and streaming error handling, DHT port reuse, and single-user
  loopback address advertisement.
