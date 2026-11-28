# stremio-worker

`stremio-worker` is a long-running movie and series crawler with two content
modes: `movies` and `shows`. Run `all` to crawl both modes in one worker
process, or run either mode separately. Each mode refreshes every page available
from Cinemeta Popular and, when configured, every page of TMDB Popular and
daily/weekly Trending. It uses the ranking rows as its work queue, searching
for torrent hashes for every ranked movie and every episode listed for a
ranked show.

For each uncached hash, the worker tries the configured `.torrent` cache
providers, then uses librqbit's DHT and BitTorrent metadata exchange. It checks
that the downloaded info dictionary hashes to the requested info hash and
writes it directly to the shared PostgreSQL `torrent_metadata` table. The
worker also warms a Redis hot cache; the Rust streaming server checks Redis and
then PostgreSQL before starting DHT resolution. PostgreSQL remains authoritative
and Redis entries expire after 7 days. The cache contains torrent metainfo and
file lists, not media bytes. No Stremio client change is required.

Ranking sources such as Cinemeta and TMDB contain titles, not torrent hashes.
The worker searches the configured torrent index to discover hashes, then
fetches their metainfo itself. This runs entirely in the worker; there is no
separate torrent service to deploy.

## Run

Run one long-lived worker with `all` to crawl movies and shows. The worker
applies its SQL migrations at startup, completes a full crawl, then repeats it
every 24 hours by default. If a crawl cycle fails, it retries after five
minutes.

```sh
DATABASE_URL=postgres://stremio:secret@localhost/stremio \
  REDIS_HOST=localhost REDIS_PORT=6379 REDIS_PASSWORD=secret \
  cargo run --manifest-path worker/Cargo.toml -- all
```

Build a standalone worker image from the repository root and run either mode:

```sh
docker build -f worker/Dockerfile -t stremio-worker .
docker run --rm -e DATABASE_URL=postgres://stremio:secret@host.docker.internal/stremio stremio-worker all
```

The worker needs outbound HTTPS for ranking and torrent sources, plus outbound
UDP for DHT lookups. In Kubernetes, run one long-lived worker container with
the `all` argument and one server container.

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | required | PostgreSQL connection string shared with the Rust server |
| `REDIS_HOST` | unset | Redis host for the shared torrent metainfo hot cache |
| `REDIS_PORT` | `6379` | Redis TCP port |
| `REDIS_DB` | `0` | Redis database number |
| `REDIS_USERNAME` | unset | Optional Redis ACL username |
| `REDIS_PASSWORD` | unset | Optional Redis password |
| `CINEMETA_BASE_URL` | `https://v3-cinemeta.strem.io` | Cinemeta service base URL |
| `STREMIO_WORKER_DETAIL_CONCURRENCY` | `8` | Concurrent Cinemeta detail requests |
| `TMDB_READ_ACCESS_TOKEN` | unset | Enables TMDB Popular and daily/weekly Trending rankings |
| `STREMIO_WORKER_RANKING_PAGES` | `0` | TMDB page cap; `0` follows each feed through its last page |
| `STREMIO_WORKER_TORRENT_INDEX_URL` | `https://apibay.org` | Torrent search API base URL |
| `STREMIO_WORKER_TORRENT_PROVIDERS` | iTorrents net/org | Comma-separated `.torrent` URL templates containing `{hash}`; set empty to use DHT only |
| `STREMIO_WORKER_TORRENT_CONCURRENCY` | `4` | Concurrent title searches and metainfo lookups |
| `STREMIO_WORKER_TORRENT_WARM_TIMEOUT_SECS` | `180` | Maximum DHT metadata lookup time for one hash |
| `STREMIO_WORKER_CRAWL_INTERVAL_SECS` | `86400` | Delay between successful full crawl cycles |
| `STREMIO_WORKER_STATE_DIR` | system temp directory | librqbit worker state directory |
| `RUST_LOG` | `info` | `tracing` filter, for example `stremio_worker=debug` |

The default behavior has no title, episode, result, or Cinemeta page cap. TMDB
pagination follows the page count returned by each feed; set
`STREMIO_WORKER_RANKING_PAGES` to a positive value to cap it. Each cycle
rechecks every ranked title and skips metainfo already stored in PostgreSQL, so
new rankings or newly indexed torrents are picked up on later cycles.

TMDB API use is optional and requires a read access token. Review TMDB's
[non-commercial use and attribution requirements](https://developer.themoviedb.org/docs/faq)
before enabling it; any consuming product must display the required TMDB
attribution. Trakt is not included as a persistent crawler source because its
[API use policy prohibits bulk harvesting and catalog mirroring](https://developer.trakt.tv/docs/api-use-policy).
