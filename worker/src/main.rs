use std::{env, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, bail};
use futures_util::future::join_all;
use futures_util::stream::{self, StreamExt};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, DhtSessionConfig, Session, SessionOptions,
};
use librqbit_core::torrent_metainfo::torrent_from_bytes;
use redis::{
    AsyncCommands, ConnectionAddr, IntoConnectionInfo, RedisConnectionInfo, aio::ConnectionManager,
};
use serde_json::Value;
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use tokio::sync::Mutex;
use tracing::{error, info, warn};

const DEFAULT_CINEMETA_BASE_URL: &str = "https://v3-cinemeta.strem.io";
const DEFAULT_TORRENT_INDEX_URL: &str = "https://apibay.org";
const CATALOG_PAGE_SIZE: usize = 100;
const DEFAULT_DETAIL_CONCURRENCY: usize = 8;
const TMDB_PAGE_SIZE: usize = 20;
const TMDB_BASE_URL: &str = "https://api.themoviedb.org/3";
const MAX_RETRIES: usize = 3;
const DEFAULT_CRAWL_INTERVAL_SECS: u64 = 24 * 60 * 60;
const DEFAULT_ERROR_RETRY_SECS: u64 = 5 * 60;
const DEFAULT_TORRENT_CONCURRENCY: usize = 4;
const DEFAULT_TORRENT_WARM_TIMEOUT_SECS: u64 = 180;
const MAX_TORRENT_FILE_SIZE: usize = 4 * 1024 * 1024;
const TORRENT_METADATA_REDIS_PREFIX: &str = "stremio:torrent-info:";
const TORRENT_METADATA_REDIS_TTL_SECS: u64 = 7 * 24 * 60 * 60;
const DEFAULT_TORRENT_PROVIDERS: &[&str] = &[
    "https://itorrents.net/torrent/{hash}.torrent",
    "https://itorrents.org/torrent/{hash}.torrent",
];

#[derive(Clone, Copy, Debug)]
struct MediaType {
    cli_name: &'static str,
    cinemeta_name: &'static str,
}

impl MediaType {
    fn from_cli(value: &str) -> Result<Self> {
        match value {
            "movies" => Ok(Self {
                cli_name: "movies",
                cinemeta_name: "movie",
            }),
            "shows" => Ok(Self {
                cli_name: "shows",
                cinemeta_name: "series",
            }),
            _ => bail!("unknown mode '{value}'; expected 'movies' or 'shows'"),
        }
    }
}

#[derive(Clone, Debug)]
struct CatalogItem {
    id: String,
    name: String,
    top_rank: i32,
    preview: Value,
}

#[derive(Debug)]
struct StoredItem {
    id: String,
    name: String,
    top_rank: i32,
    metadata: Value,
    has_full_metadata: bool,
}

struct CatalogCrawl {
    items: Vec<CatalogItem>,
}

#[derive(Clone, Debug)]
struct RankingItem {
    provider_item_id: String,
    imdb_id: Option<String>,
    name: String,
    rank: i32,
}

struct RankingFeed {
    catalog_id: String,
    items: Vec<RankingItem>,
}

#[derive(Debug)]
struct RankedTitle {
    imdb_id: Option<String>,
    name: String,
    metadata: Option<Value>,
}

struct WorkerConfig {
    media_type: MediaType,
    cinemeta_base_url: String,
    detail_concurrency: usize,
    ranking_pages: usize,
    tmdb_token: Option<String>,
    torrent_index_url: String,
    torrent_providers: Vec<String>,
    torrent_concurrency: usize,
    torrent_warm_timeout: Duration,
    crawl_interval: Duration,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let mut args = env::args().skip(1);
    let mode = args
        .next()
        .ok_or_else(|| anyhow!("usage: stremio-worker <all|movies|shows>"))?;
    if args.next().is_some() {
        bail!("usage: stremio-worker <all|movies|shows>");
    }
    let media_types = match mode.as_str() {
        "all" => vec![
            MediaType::from_cli("movies")?,
            MediaType::from_cli("shows")?,
        ],
        _ => vec![MediaType::from_cli(&mode)?],
    };

    let database_url = env::var("DATABASE_URL").context("DATABASE_URL is required")?;
    let base_url = env::var("CINEMETA_BASE_URL")
        .unwrap_or_else(|_| DEFAULT_CINEMETA_BASE_URL.to_string())
        .trim_end_matches('/')
        .to_string();
    let detail_concurrency = env_usize(
        "STREMIO_WORKER_DETAIL_CONCURRENCY",
        DEFAULT_DETAIL_CONCURRENCY,
    )?;
    let torrent_concurrency = env_usize(
        "STREMIO_WORKER_TORRENT_CONCURRENCY",
        DEFAULT_TORRENT_CONCURRENCY,
    )?;
    let ranking_pages = env_usize("STREMIO_WORKER_RANKING_PAGES", 0)?;
    let torrent_warm_timeout = Duration::from_secs(env_u64(
        "STREMIO_WORKER_TORRENT_WARM_TIMEOUT_SECS",
        DEFAULT_TORRENT_WARM_TIMEOUT_SECS,
    )?);
    let crawl_interval = Duration::from_secs(env_u64(
        "STREMIO_WORKER_CRAWL_INTERVAL_SECS",
        DEFAULT_CRAWL_INTERVAL_SECS,
    )?);
    if detail_concurrency == 0 || torrent_concurrency == 0 {
        bail!("worker concurrency values must be greater than zero");
    }
    if torrent_warm_timeout.is_zero() || crawl_interval.is_zero() {
        bail!("torrent warm timeout and crawl interval must be greater than zero");
    }

    let tmdb_token = env::var("TMDB_READ_ACCESS_TOKEN")
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty());
    let torrent_index_url = env::var("STREMIO_WORKER_TORRENT_INDEX_URL")
        .unwrap_or_else(|_| DEFAULT_TORRENT_INDEX_URL.to_string())
        .trim_end_matches('/')
        .to_string();
    let torrent_providers: Vec<String> = match env::var("STREMIO_WORKER_TORRENT_PROVIDERS") {
        Ok(value) => value
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect(),
        Err(_) => DEFAULT_TORRENT_PROVIDERS
            .iter()
            .map(|value| (*value).to_string())
            .collect(),
    };

    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .user_agent(concat!("stremio-worker/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("building HTTP client")?;
    let torrent_client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(20))
        .user_agent(concat!("stremio-worker/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("building torrent provider client")?;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .context("connecting to PostgreSQL")?;
    let metadata_redis = metadata_redis_from_env().await;

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .context("applying worker database migrations")?;

    let session_dir = env::var_os("STREMIO_WORKER_STATE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| env::temp_dir().join("stremio-worker"));
    std::fs::create_dir_all(&session_dir)
        .with_context(|| format!("creating worker state directory {}", session_dir.display()))?;
    let session = Session::new_with_opts(
        session_dir,
        SessionOptions {
            dht: Some(DhtSessionConfig {
                port: Some(0),
                persistence: None,
                ..Default::default()
            }),
            concurrent_init_limit: Some(torrent_concurrency),
            runtime_worker_threads: Some(4),
            ..Default::default()
        },
    )
    .await
    .context("starting worker BitTorrent session")?;

    let configs = media_types
        .into_iter()
        .map(|media_type| WorkerConfig {
            media_type,
            cinemeta_base_url: base_url.clone(),
            detail_concurrency,
            ranking_pages,
            tmdb_token: tmdb_token.clone(),
            torrent_index_url: torrent_index_url.clone(),
            torrent_providers: torrent_providers.clone(),
            torrent_concurrency,
            torrent_warm_timeout,
            crawl_interval,
        })
        .collect::<Vec<_>>();
    join_all(configs.iter().map(|config| {
        run_worker_loop(
            &client,
            &torrent_client,
            &pool,
            metadata_redis.as_ref(),
            &session,
            config,
        )
    }))
    .await;
    Ok(())
}

async fn run_worker_loop(
    client: &reqwest::Client,
    torrent_client: &reqwest::Client,
    pool: &PgPool,
    metadata_redis: Option<&ConnectionManager>,
    session: &Arc<Session>,
    config: &WorkerConfig,
) {
    loop {
        info!(
            mode = config.media_type.cli_name,
            "starting continuous crawl cycle"
        );
        let delay = match crawl_cycle(
            client,
            torrent_client,
            pool,
            metadata_redis,
            session,
            config,
        )
        .await
        {
            Ok(()) => config.crawl_interval,
            Err(error) => {
                error!(mode = config.media_type.cli_name, error = %error, "crawl cycle failed; retrying");
                Duration::from_secs(DEFAULT_ERROR_RETRY_SECS)
            }
        };
        tokio::time::sleep(delay).await;
    }
}

async fn crawl_cycle(
    client: &reqwest::Client,
    torrent_client: &reqwest::Client,
    pool: &PgPool,
    metadata_redis: Option<&ConnectionManager>,
    session: &Arc<Session>,
    config: &WorkerConfig,
) -> Result<()> {
    let mut refresh_error = None;
    match crawl_catalog(client, &config.cinemeta_base_url, config.media_type).await {
        Ok(catalog) => {
            info!(
                mode = config.media_type.cli_name,
                count = catalog.items.len(),
                "Cinemeta catalog crawl complete"
            );
            let media_type = config.media_type;
            let detail_concurrency = config.detail_concurrency;
            let items = stream::iter(catalog.items.into_iter().map(|item| {
                let client = client.clone();
                let base_url = config.cinemeta_base_url.clone();
                async move {
                    match fetch_detail(&client, &base_url, media_type, &item.id).await {
                        Ok(metadata) => {
                            let name = metadata
                                .get("name")
                                .and_then(Value::as_str)
                                .filter(|name| !name.trim().is_empty())
                                .unwrap_or(&item.name)
                                .to_string();
                            StoredItem {
                                id: item.id,
                                name,
                                top_rank: item.top_rank,
                                metadata,
                                has_full_metadata: true,
                            }
                        }
                        Err(error) => {
                            warn!(id = %item.id, error = %error, "metadata detail fetch failed; retaining catalog preview");
                            StoredItem {
                                id: item.id,
                                name: item.name,
                                top_rank: item.top_rank,
                                metadata: item.preview,
                                has_full_metadata: false,
                            }
                        }
                    }
                }
            }))
            .buffer_unordered(detail_concurrency)
            .collect::<Vec<_>>()
            .await;

            let detail_failures = items.iter().filter(|item| !item.has_full_metadata).count();
            persist_catalog(pool, config.media_type, &items, detail_failures == 0).await?;
            info!(
                mode = config.media_type.cli_name,
                stored = items.len(),
                detail_failures,
                "Cinemeta metadata stored"
            );
            if detail_failures > 0 {
                refresh_error = Some(anyhow!("{detail_failures} Cinemeta detail requests failed"));
            }
        }
        Err(error) => {
            warn!(%error, "Cinemeta catalog refresh failed; continuing with stored rankings");
            refresh_error = Some(error);
        }
    }

    if let Some(token) = &config.tmdb_token {
        if let Err(error) = crawl_tmdb_rankings(
            client,
            pool,
            token,
            config.media_type,
            config.ranking_pages,
            config.detail_concurrency,
        )
        .await
        {
            warn!(%error, "TMDB ranking refresh failed; continuing with stored rankings");
            refresh_error.get_or_insert(error);
        }
    }

    match refresh_ranked_details(client, pool, config).await {
        Ok(0) => {}
        Ok(failures) => {
            refresh_error.get_or_insert_with(|| {
                anyhow!("{failures} ranking metadata detail requests failed")
            });
        }
        Err(error) => {
            warn!(%error, "could not refresh metadata for all ranked titles");
            refresh_error.get_or_insert(error);
        }
    }

    prefetch_ranked_torrents(
        client,
        torrent_client,
        pool,
        metadata_redis,
        session,
        config,
    )
    .await?;
    if let Some(error) = refresh_error {
        return Err(error);
    }
    Ok(())
}

async fn refresh_ranked_details(
    client: &reqwest::Client,
    pool: &PgPool,
    config: &WorkerConfig,
) -> Result<usize> {
    let ids = sqlx::query_scalar::<_, String>(
        r#"
        SELECT DISTINCT rankings.imdb_id
        FROM stremio_worker_rankings AS rankings
        LEFT JOIN stremio_worker_metadata AS metadata
          ON metadata.media_type = rankings.media_type
         AND metadata.imdb_id = rankings.imdb_id
        WHERE rankings.media_type = $1
          AND rankings.imdb_id IS NOT NULL
          AND metadata.detail_fetched_at IS NULL
        ORDER BY rankings.imdb_id
        "#,
    )
    .bind(config.media_type.cinemeta_name)
    .fetch_all(pool)
    .await
    .context("finding ranked titles without full metadata")?;

    if ids.is_empty() {
        return Ok(0);
    }
    info!(
        mode = config.media_type.cli_name,
        count = ids.len(),
        "fetching metadata for ranked titles missing episode details"
    );

    let results = stream::iter(ids.into_iter().map(|id| {
        let client = client.clone();
        let pool = pool.clone();
        let base_url = config.cinemeta_base_url.clone();
        let media_type = config.media_type;
        async move {
            let metadata = fetch_detail(&client, &base_url, media_type, &id).await?;
            let name = metadata
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.trim().is_empty())
                .unwrap_or(&id)
                .to_string();
            sqlx::query(
                r#"
                INSERT INTO stremio_worker_metadata
                    (media_type, imdb_id, name, metadata, detail_fetched_at, last_seen_at, updated_at)
                VALUES ($1, $2, $3, $4, now(), now(), now())
                ON CONFLICT (media_type, imdb_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    metadata = EXCLUDED.metadata,
                    detail_fetched_at = now(),
                    last_seen_at = now(),
                    updated_at = now()
                "#,
            )
            .bind(media_type.cinemeta_name)
            .bind(&id)
            .bind(name)
            .bind(metadata)
            .execute(&pool)
            .await
            .with_context(|| format!("storing ranked metadata for {id}"))?;
            Ok::<(), anyhow::Error>(())
        }
    }))
    .buffer_unordered(config.detail_concurrency)
    .collect::<Vec<_>>()
    .await;

    let mut failures = 0;
    for result in results {
        if let Err(error) = result {
            failures += 1;
            warn!(%error, "ranked title metadata fetch failed");
        }
    }
    Ok(failures)
}

async fn prefetch_ranked_torrents(
    client: &reqwest::Client,
    torrent_client: &reqwest::Client,
    pool: &PgPool,
    metadata_redis: Option<&ConnectionManager>,
    session: &Arc<Session>,
    config: &WorkerConfig,
) -> Result<()> {
    let titles = ranked_titles(pool, config.media_type).await?;
    if titles.is_empty() {
        info!(
            mode = config.media_type.cli_name,
            "no ranked titles are stored yet"
        );
        return Ok(());
    }

    info!(
        mode = config.media_type.cli_name,
        titles = titles.len(),
        "discovering torrent candidates for every ranked title"
    );
    let seen_hashes = Arc::new(Mutex::new(std::collections::HashSet::new()));
    let results = stream::iter(titles.into_iter().map(|title| {
        let client = client.clone();
        let torrent_client = torrent_client.clone();
        let pool = pool.clone();
        let metadata_redis = metadata_redis.cloned();
        let session = Arc::clone(session);
        let seen_hashes = Arc::clone(&seen_hashes);
        async move {
            let queries = torrent_search_queries(config.media_type, &title);
            let mut title_hashes = std::collections::HashSet::new();
            let mut warmed = 0;
            let mut already_cached = 0;
            let mut failures = 0;
            for query in queries {
                let found =
                    match search_torrent_hashes(&client, &config.torrent_index_url, &query).await {
                        Ok(found) => found,
                        Err(error) => {
                            failures += 1;
                            warn!(imdb_id = ?title.imdb_id, query, error = %error, "torrent index lookup failed");
                            continue;
                        }
                    };
                for hash in found {
                    title_hashes.insert(hash.clone());
                    if !seen_hashes.lock().await.insert(hash.clone()) {
                        continue;
                    }
                    match warm_torrent_metadata(
                        &torrent_client,
                        &pool,
                        metadata_redis.as_ref(),
                        &session,
                        &hash,
                        &config.torrent_providers,
                        config.torrent_warm_timeout,
                    )
                    .await
                    {
                        Ok(true) => warmed += 1,
                        Ok(false) => already_cached += 1,
                        Err(error) => {
                            failures += 1;
                            warn!(info_hash = %hash, error = %error, "torrent metainfo prefetch failed");
                        }
                    }
                }
            }
            info!(
                imdb_id = ?title.imdb_id,
                title = %title.name,
                torrent_hashes = title_hashes.len(),
                warmed,
                already_cached,
                failures,
                "ranked title prefetch complete"
            );
            (warmed, already_cached, failures)
        }
    }))
    .buffer_unordered(config.torrent_concurrency)
    .collect::<Vec<_>>()
    .await;
    let (warmed, already_cached, failures) = results.into_iter().fold(
        (0, 0, 0),
        |(warmed, cached, failures), (next_warmed, next_cached, next_failures)| {
            (
                warmed + next_warmed,
                cached + next_cached,
                failures + next_failures,
            )
        },
    );
    info!(
        mode = config.media_type.cli_name,
        warmed, already_cached, failures, "ranked torrent metainfo prefetch pass complete"
    );
    if failures > 0 {
        bail!("torrent prefetch had {failures} search or metainfo failures");
    }
    Ok(())
}

async fn ranked_titles(pool: &PgPool, media_type: MediaType) -> Result<Vec<RankedTitle>> {
    let rows = sqlx::query(
        r#"
        WITH ranked AS (
            SELECT DISTINCT ON (
                       CASE WHEN imdb_id IS NOT NULL
                            THEN 'imdb:' || imdb_id
                            ELSE source || ':' || catalog_id || ':' || provider_item_id
                       END
                   )
                   imdb_id, name AS ranking_name, rank AS best_rank
            FROM stremio_worker_rankings
            WHERE media_type = $1
            ORDER BY CASE WHEN imdb_id IS NOT NULL
                          THEN 'imdb:' || imdb_id
                          ELSE source || ':' || catalog_id || ':' || provider_item_id
                     END,
                     rank, source, catalog_id
        )
        SELECT ranked.imdb_id,
               COALESCE(metadata.name, ranked.ranking_name) AS name,
               metadata.metadata
        FROM ranked
        LEFT JOIN stremio_worker_metadata AS metadata
          ON metadata.media_type = $1 AND metadata.imdb_id = ranked.imdb_id
        ORDER BY ranked.best_rank, ranked.imdb_id
        "#,
    )
    .bind(media_type.cinemeta_name)
    .fetch_all(pool)
    .await
    .context("reading ranked titles for torrent prefetch")?;

    rows.into_iter()
        .map(|row| {
            Ok(RankedTitle {
                imdb_id: row.try_get("imdb_id")?,
                name: row.try_get("name")?,
                metadata: row.try_get("metadata")?,
            })
        })
        .collect()
}

async fn search_torrent_hashes(
    client: &reqwest::Client,
    index_url: &str,
    query: &str,
) -> Result<Vec<String>> {
    let url = format!("{index_url}/q.php");
    let response = client
        .get(url)
        .query(&[("q", query)])
        .send()
        .await
        .with_context(|| format!("searching torrent index for {query:?}"))?
        .error_for_status()
        .with_context(|| format!("torrent index rejected search for {query:?}"))?;
    let results = response
        .json::<Vec<Value>>()
        .await
        .with_context(|| format!("decoding torrent index results for {query:?}"))?;

    let mut torrents = results
        .iter()
        .filter_map(|item| {
            let hash = item.get("info_hash")?.as_str()?.trim().to_ascii_lowercase();
            let category = json_integer(item.get("category")?)?;
            if !is_info_hash(&hash) || !(200..300).contains(&category) {
                return None;
            }
            Some((
                hash,
                item.get("seeders")
                    .and_then(json_integer)
                    .unwrap_or_default(),
            ))
        })
        .collect::<Vec<_>>();
    torrents.sort_unstable_by(|left, right| right.1.cmp(&left.1));
    Ok(torrents.into_iter().map(|(hash, _)| hash).collect())
}

fn torrent_search_queries(media_type: MediaType, title: &RankedTitle) -> Vec<String> {
    if media_type.cinemeta_name == "movie" {
        let year = title
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("releaseInfo").or_else(|| metadata.get("year")))
            .and_then(Value::as_str)
            .and_then(|value| value.get(..4))
            .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()));
        return vec![match year {
            Some(year) => format!("{} {year}", title.name),
            None => title.name.clone(),
        }];
    }

    let mut queries = vec![title.name.clone()];
    let mut seasons = std::collections::BTreeSet::new();
    for (season, episode) in series_episode_requests(title) {
        seasons.insert(season);
        queries.push(format!("{} S{season:02}E{episode:02}", title.name));
    }
    for season in seasons {
        queries.push(format!("{} S{season:02}", title.name));
        queries.push(format!("{} Season {season}", title.name));
    }
    let mut seen = std::collections::HashSet::new();
    queries.retain(|query| !query.trim().is_empty() && seen.insert(query.to_lowercase()));
    queries
}

fn series_episode_requests(title: &RankedTitle) -> Vec<(i64, i64)> {
    let mut episodes = title
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("videos"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|video| {
            let (season, episode) = video_season_episode(video)?;
            (season >= 0 && episode > 0).then_some((season, episode))
        })
        .collect::<Vec<_>>();
    episodes.sort_unstable_by(|left, right| right.cmp(left));
    episodes.dedup();

    if episodes.is_empty() {
        return Vec::new();
    }
    episodes
}

fn video_season_episode(video: &Value) -> Option<(i64, i64)> {
    let season = video.get("season").and_then(json_integer).or_else(|| {
        video
            .get("id")
            .and_then(Value::as_str)
            .and_then(parse_episode_id)
            .map(|value| value.0)
    })?;
    let episode = video
        .get("episode")
        .and_then(json_integer)
        .or_else(|| video.get("number").and_then(json_integer))
        .or_else(|| {
            video
                .get("id")
                .and_then(Value::as_str)
                .and_then(parse_episode_id)
                .map(|value| value.1)
        })?;
    Some((season, episode))
}

fn json_integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
}

fn parse_episode_id(id: &str) -> Option<(i64, i64)> {
    let mut parts = id.rsplit(':');
    let episode = parts.next()?.parse().ok()?;
    let season = parts.next()?.parse().ok()?;
    Some((season, episode))
}

fn is_info_hash(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn env_usize(name: &str, default: usize) -> Result<usize> {
    match env::var(name) {
        Ok(value) => value
            .parse::<usize>()
            .with_context(|| format!("{name} must be a positive integer")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("reading {name}")),
    }
}

fn env_u64(name: &str, default: u64) -> Result<u64> {
    match env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .with_context(|| format!("{name} must be a positive integer")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("reading {name}")),
    }
}

async fn warm_torrent_metadata(
    client: &reqwest::Client,
    pool: &PgPool,
    metadata_redis: Option<&ConnectionManager>,
    session: &Arc<Session>,
    info_hash: &str,
    providers: &[String],
    timeout_duration: Duration,
) -> Result<bool> {
    let info_hash_bytes = decode_info_hash(info_hash)?;
    let existing = sqlx::query_scalar::<_, Vec<u8>>(
        "SELECT info_dict FROM torrent_metadata WHERE info_hash = $1",
    )
    .bind(info_hash_bytes.as_slice())
    .fetch_optional(pool)
    .await
    .context("checking cached torrent metadata")?;
    if let Some(info_dict) = existing {
        if let Some(cache) = metadata_redis
            && let Err(error) = cache_torrent_info_dict(cache, info_hash, &info_dict).await
        {
            warn!(info_hash, error = %error, "could not warm Redis from PostgreSQL torrent metadata");
        }
        return Ok(false);
    }

    for provider in providers {
        let url = provider.replace("{hash}", info_hash);
        match client.get(&url).send().await {
            Ok(response) if response.status().is_success() => match response.bytes().await {
                Ok(bytes) if bytes.len() <= MAX_TORRENT_FILE_SIZE => {
                    match persist_verified_torrent(
                        pool,
                        metadata_redis,
                        info_hash,
                        &bytes,
                        "provider",
                    )
                    .await
                    {
                        Ok(()) => {
                            info!(info_hash, source = "provider", "torrent metainfo stored");
                            return Ok(true);
                        }
                        Err(error) => {
                            warn!(info_hash, provider = %url, error = %error, "provider returned unusable torrent metainfo")
                        }
                    }
                }
                Ok(_) => {
                    warn!(info_hash, provider = %url, "provider torrent file exceeded the size limit")
                }
                Err(error) => {
                    warn!(info_hash, provider = %url, error = %error, "could not read provider torrent file")
                }
            },
            Ok(response) => {
                warn!(info_hash, provider = %url, status = %response.status(), "torrent metadata provider missed")
            }
            Err(error) => {
                warn!(info_hash, provider = %url, error = %error, "torrent metadata provider request failed")
            }
        }
    }

    let magnet = format!("magnet:?xt=urn:btih:{info_hash}");
    let add = session.add_torrent(
        AddTorrent::from_url(magnet),
        Some(AddTorrentOptions {
            list_only: true,
            ..Default::default()
        }),
    );
    let response = tokio::time::timeout(timeout_duration, add)
        .await
        .with_context(|| format!("DHT metadata lookup timed out for {info_hash}"))?
        .with_context(|| format!("DHT metadata lookup failed for {info_hash}"))?;
    let bytes = match response {
        AddTorrentResponse::ListOnly(result) => result.torrent_bytes,
        AddTorrentResponse::Added(_, handle) | AddTorrentResponse::AlreadyManaged(_, handle) => {
            handle.with_metadata(|metadata| metadata.torrent_bytes.clone())?
        }
    };
    persist_verified_torrent(pool, metadata_redis, info_hash, &bytes, "swarm").await?;
    info!(info_hash, source = "swarm", "torrent metainfo stored");
    Ok(true)
}

async fn persist_verified_torrent(
    pool: &PgPool,
    metadata_redis: Option<&ConnectionManager>,
    expected_hash: &str,
    torrent_bytes: &[u8],
    source: &str,
) -> Result<()> {
    let torrent = torrent_from_bytes(torrent_bytes).context("parsing torrent metainfo")?;
    let actual_hash = torrent.info_hash.as_string();
    if actual_hash != expected_hash {
        bail!("torrent info hash mismatch: expected {expected_hash}, got {actual_hash}");
    }
    let info_dict = torrent.info.raw_bytes.as_ref();
    let info_hash_bytes = decode_info_hash(expected_hash)?;
    let name = torrent
        .info
        .data
        .name
        .as_ref()
        .map(|name| String::from_utf8_lossy(name.as_ref()).into_owned())
        .unwrap_or_else(|| expected_hash.to_string());
    let file_count = torrent.info.data.files.as_ref().map_or(1_i32, |files| {
        i32::try_from(files.len()).unwrap_or(i32::MAX)
    });
    sqlx::query(
        r#"
        INSERT INTO torrent_metadata (info_hash, name, file_count, source, info_dict)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (info_hash) DO NOTHING
        "#,
    )
    .bind(info_hash_bytes.as_slice())
    .bind(name)
    .bind(file_count)
    .bind(source)
    .bind(info_dict)
    .execute(pool)
    .await
    .with_context(|| format!("persisting verified metainfo for {expected_hash}"))?;
    if let Some(cache) = metadata_redis
        && let Err(error) = cache_torrent_info_dict(cache, expected_hash, info_dict).await
    {
        warn!(info_hash = expected_hash, error = %error, "could not cache verified torrent metainfo in Redis");
    }
    Ok(())
}

async fn cache_torrent_info_dict(
    manager: &ConnectionManager,
    info_hash: &str,
    info_dict: &[u8],
) -> Result<()> {
    let mut connection = manager.clone();
    connection
        .set_ex::<_, _, ()>(
            format!("{TORRENT_METADATA_REDIS_PREFIX}{info_hash}"),
            info_dict,
            TORRENT_METADATA_REDIS_TTL_SECS,
        )
        .await
        .with_context(|| format!("writing Redis torrent metadata key for {info_hash}"))
}

async fn metadata_redis_from_env() -> Option<ConnectionManager> {
    let host = match env::var("REDIS_HOST") {
        Ok(host) if !host.trim().is_empty() => host,
        Ok(_) | Err(env::VarError::NotPresent) => {
            info!("REDIS_HOST is not set; Redis torrent metainfo cache is disabled");
            return None;
        }
        Err(error) => {
            warn!(error = %error, "could not read REDIS_HOST; Redis torrent metainfo cache is disabled");
            return None;
        }
    };
    let port = env::var("REDIS_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(6379);
    let db = env::var("REDIS_DB")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);
    let mut redis_settings = RedisConnectionInfo::default().set_db(db);
    if let Ok(username) = env::var("REDIS_USERNAME") {
        if !username.is_empty() {
            redis_settings = redis_settings.set_username(username);
        }
    }
    if let Ok(password) = env::var("REDIS_PASSWORD") {
        if !password.is_empty() {
            redis_settings = redis_settings.set_password(password);
        }
    }
    let address = match ConnectionAddr::Tcp(host, port).into_connection_info() {
        Ok(address) => address,
        Err(error) => {
            warn!(error = %error, "invalid Redis address; Redis torrent metainfo cache is disabled");
            return None;
        }
    };
    let client = match redis::Client::open(address.set_redis_settings(redis_settings)) {
        Ok(client) => client,
        Err(error) => {
            warn!(error = %error, "invalid Redis configuration; Redis torrent metainfo cache is disabled");
            return None;
        }
    };
    match tokio::time::timeout(Duration::from_secs(3), ConnectionManager::new(client)).await {
        Ok(Ok(connection)) => {
            info!("Redis torrent metainfo cache enabled");
            Some(connection)
        }
        Ok(Err(error)) => {
            warn!(error = %error, "could not connect to Redis; Redis torrent metainfo cache is disabled");
            None
        }
        Err(_) => {
            warn!("Redis connection timed out; Redis torrent metainfo cache is disabled");
            None
        }
    }
}

fn decode_info_hash(value: &str) -> Result<Vec<u8>> {
    if !is_info_hash(value) {
        bail!("invalid 20-byte info hash {value:?}");
    }
    (0..value.len())
        .step_by(2)
        .map(|index| {
            u8::from_str_radix(&value[index..index + 2], 16)
                .with_context(|| format!("decoding info hash {value:?}"))
        })
        .collect()
}

async fn crawl_catalog(
    client: &reqwest::Client,
    base_url: &str,
    media_type: MediaType,
) -> Result<CatalogCrawl> {
    let mut items = Vec::new();
    let mut seen = std::collections::HashSet::new();

    let mut page = 0_usize;
    loop {
        let skip = page * CATALOG_PAGE_SIZE;
        let url = format!(
            "{base_url}/catalog/{}/top/skip={skip}.json",
            media_type.cinemeta_name
        );
        let payload = fetch_json(client, &url)
            .await
            .with_context(|| format!("fetching catalog page with skip={skip}"))?;
        let metas = payload
            .get("metas")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("catalog response at skip={skip} has no metas array"))?;
        let page_count = metas.len();
        let before = seen.len();

        for (offset, value) in metas.iter().enumerate() {
            let Some(id) = value.get("id").and_then(Value::as_str) else {
                continue;
            };
            if !is_imdb_id(id) || !seen.insert(id.to_string()) {
                continue;
            }
            let Some(name) = value
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.trim().is_empty())
            else {
                continue;
            };
            let top_rank = i32::try_from(skip + offset + 1).context("catalog rank exceeds i32")?;
            items.push(CatalogItem {
                id: id.to_string(),
                name: name.to_string(),
                top_rank,
                preview: value.clone(),
            });
        }

        info!(
            mode = media_type.cli_name,
            skip,
            page_items = page_count,
            total_items = items.len(),
            "read catalog page"
        );
        if page_count < CATALOG_PAGE_SIZE || seen.len() == before {
            break;
        }
        page = page
            .checked_add(1)
            .context("Cinemeta catalog page counter overflow")?;
    }

    if items.is_empty() {
        bail!(
            "Cinemeta returned no valid items for the {} catalog",
            media_type.cli_name
        );
    }
    Ok(CatalogCrawl { items })
}

fn is_imdb_id(id: &str) -> bool {
    id.strip_prefix("tt").is_some_and(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    })
}

async fn fetch_detail(
    client: &reqwest::Client,
    base_url: &str,
    media_type: MediaType,
    id: &str,
) -> Result<Value> {
    let url = format!("{base_url}/meta/{}/{id}.json", media_type.cinemeta_name);
    let payload = fetch_json(client, &url).await?;
    payload
        .get("meta")
        .filter(|meta| meta.is_object())
        .cloned()
        .ok_or_else(|| anyhow!("metadata response for {id} has no meta object"))
}

async fn fetch_json(client: &reqwest::Client, url: &str) -> Result<Value> {
    fetch_json_with_bearer(client, url, None).await
}

async fn fetch_json_with_bearer(
    client: &reqwest::Client,
    url: &str,
    bearer_token: Option<&str>,
) -> Result<Value> {
    for attempt in 1..=MAX_RETRIES {
        let mut request = client.get(url);
        if let Some(token) = bearer_token {
            request = request.bearer_auth(token);
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                return response
                    .json::<Value>()
                    .await
                    .with_context(|| format!("decoding JSON response from {url}"));
            }
            Ok(response) => {
                let status = response.status();
                let retryable = status == reqwest::StatusCode::TOO_MANY_REQUESTS
                    || status == reqwest::StatusCode::REQUEST_TIMEOUT
                    || status.is_server_error();
                if !retryable || attempt == MAX_RETRIES {
                    bail!("HTTP {status} from {url}");
                }
                warn!(%status, attempt, url, "temporary upstream response; retrying");
            }
            Err(error) => {
                if attempt == MAX_RETRIES {
                    return Err(error).with_context(|| format!("requesting {url}"));
                }
                warn!(%error, attempt, url, "upstream request failed; retrying");
            }
        }
        tokio::time::sleep(Duration::from_millis(250 * 2_u64.pow((attempt - 1) as u32))).await;
    }
    unreachable!("retry loop always returns or bails on its final attempt")
}

async fn crawl_tmdb_rankings(
    client: &reqwest::Client,
    pool: &PgPool,
    bearer_token: &str,
    media_type: MediaType,
    max_pages: usize,
    concurrency: usize,
) -> Result<()> {
    let tmdb_type = if media_type.cinemeta_name == "movie" {
        "movie"
    } else {
        "tv"
    };
    for (catalog_id, endpoint) in [
        ("popular", format!("{TMDB_BASE_URL}/{tmdb_type}/popular")),
        (
            "trending_day",
            format!("{TMDB_BASE_URL}/trending/{tmdb_type}/day"),
        ),
        (
            "trending_week",
            format!("{TMDB_BASE_URL}/trending/{tmdb_type}/week"),
        ),
    ] {
        let feed = fetch_tmdb_feed(
            client,
            bearer_token,
            media_type,
            &catalog_id,
            &endpoint,
            max_pages,
            concurrency,
        )
        .await?;
        persist_ranking_feed(pool, media_type, "tmdb", &feed).await?;
        info!(
            mode = media_type.cli_name,
            catalog = catalog_id,
            count = feed.items.len(),
            "stored TMDB ranking feed"
        );
    }
    Ok(())
}

async fn fetch_tmdb_feed(
    client: &reqwest::Client,
    bearer_token: &str,
    media_type: MediaType,
    catalog_id: &str,
    endpoint: &str,
    max_pages: usize,
    concurrency: usize,
) -> Result<RankingFeed> {
    let tmdb_type = if media_type.cinemeta_name == "movie" {
        "movie"
    } else {
        "tv"
    };
    let mut provider_items = Vec::new();
    let mut page = 1_usize;
    loop {
        let url = format!("{endpoint}?page={page}&language=en-US");
        let payload = fetch_json_with_bearer(client, &url, Some(bearer_token))
            .await
            .with_context(|| format!("fetching TMDB {catalog_id} page {page}"))?;
        let results = payload
            .get("results")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("TMDB {catalog_id} response has no results array"))?;
        let page_count = results.len();
        let total_pages = payload
            .get("total_pages")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(page);
        for (offset, result) in results.iter().enumerate() {
            let Some(id) = result.get("id").and_then(Value::as_i64) else {
                continue;
            };
            let Some(name) = result
                .get("title")
                .or_else(|| result.get("name"))
                .and_then(Value::as_str)
                .filter(|name| !name.trim().is_empty())
            else {
                continue;
            };
            let rank = i32::try_from((page - 1) * TMDB_PAGE_SIZE + offset + 1)
                .context("TMDB catalog rank exceeds i32")?;
            provider_items.push((id.to_string(), name.to_string(), rank));
        }
        info!(
            source = "tmdb",
            catalog = catalog_id,
            page,
            page_items = page_count,
            total_items = provider_items.len(),
            "read TMDB ranking page"
        );
        if page_count < TMDB_PAGE_SIZE
            || page >= total_pages
            || (max_pages > 0 && page >= max_pages)
        {
            break;
        }
        page = page
            .checked_add(1)
            .context("TMDB ranking page counter overflow")?;
    }
    if provider_items.is_empty() {
        bail!("TMDB returned no valid items for ranking feed {catalog_id}");
    }

    let items = stream::iter(provider_items.into_iter().map(|(id, name, rank)| {
        let client = client.clone();
        let token = bearer_token.to_owned();
        async move {
            let url = format!("{TMDB_BASE_URL}/{tmdb_type}/{id}/external_ids");
            let imdb_id = match fetch_json_with_bearer(&client, &url, Some(&token)).await {
                Ok(payload) => payload
                    .get("imdb_id")
                    .and_then(Value::as_str)
                    .filter(|id| is_imdb_id(id))
                    .map(str::to_owned),
                Err(error) => {
                    warn!(
                        %id,
                        error = %error,
                        "could not resolve TMDB id to IMDb id; retaining provider id"
                    );
                    None
                }
            };
            RankingItem {
                provider_item_id: id,
                imdb_id,
                name,
                rank,
            }
        }
    }))
    .buffer_unordered(concurrency)
    .collect::<Vec<_>>()
    .await;

    Ok(RankingFeed {
        catalog_id: catalog_id.to_string(),
        items,
    })
}

async fn persist_ranking_feed(
    pool: &PgPool,
    media_type: MediaType,
    source: &str,
    feed: &RankingFeed,
) -> Result<()> {
    let mut transaction = pool.begin().await.context("starting ranking transaction")?;
    sqlx::query(
        "DELETE FROM stremio_worker_rankings WHERE source = $1 AND catalog_id = $2 AND media_type = $3",
    )
    .bind(source)
    .bind(&feed.catalog_id)
    .bind(media_type.cinemeta_name)
    .execute(&mut *transaction)
    .await
    .with_context(|| format!("replacing {source}/{} rankings", feed.catalog_id))?;

    for item in &feed.items {
        sqlx::query(
            r#"
            INSERT INTO stremio_worker_rankings
                (source, catalog_id, media_type, provider_item_id, imdb_id, name, rank)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (source, catalog_id, media_type, provider_item_id) DO UPDATE SET
                imdb_id = EXCLUDED.imdb_id,
                name = EXCLUDED.name,
                rank = EXCLUDED.rank,
                fetched_at = now()
            "#,
        )
        .bind(source)
        .bind(&feed.catalog_id)
        .bind(media_type.cinemeta_name)
        .bind(&item.provider_item_id)
        .bind(&item.imdb_id)
        .bind(&item.name)
        .bind(item.rank)
        .execute(&mut *transaction)
        .await
        .with_context(|| {
            format!(
                "storing {source}/{} rank for {}",
                feed.catalog_id, item.provider_item_id
            )
        })?;
    }
    transaction
        .commit()
        .await
        .context("committing ranking transaction")
}

async fn persist_catalog(
    pool: &PgPool,
    media_type: MediaType,
    items: &[StoredItem],
    complete: bool,
) -> Result<()> {
    let mut transaction = pool
        .begin()
        .await
        .context("starting metadata transaction")?;
    sqlx::query(
        "INSERT INTO stremio_worker_catalog_state (media_type) VALUES ($1) ON CONFLICT DO NOTHING",
    )
    .bind(media_type.cinemeta_name)
    .execute(&mut *transaction)
    .await
    .context("initializing catalog state row")?;
    sqlx::query(
        "SELECT media_type FROM stremio_worker_catalog_state WHERE media_type = $1 FOR UPDATE",
    )
    .bind(media_type.cinemeta_name)
    .fetch_one(&mut *transaction)
    .await
    .context("locking catalog state row")?;

    sqlx::query(
        "UPDATE stremio_worker_metadata SET top_rank = NULL, updated_at = now() WHERE media_type = $1",
    )
    .bind(media_type.cinemeta_name)
    .execute(&mut *transaction)
    .await
    .context("clearing stale catalog ranks")?;

    sqlx::query(
        "DELETE FROM stremio_worker_rankings WHERE source = 'cinemeta' AND catalog_id = 'popular' AND media_type = $1",
    )
    .bind(media_type.cinemeta_name)
    .execute(&mut *transaction)
    .await
    .context("replacing Cinemeta ranking feed")?;

    for item in items {
        sqlx::query(
            r#"
            INSERT INTO stremio_worker_metadata
                (media_type, imdb_id, name, metadata, top_rank, detail_fetched_at, last_seen_at, updated_at)
            VALUES
                ($1, $2, $3, $4, $5, CASE WHEN $6 THEN now() ELSE NULL END, now(), now())
            ON CONFLICT (media_type, imdb_id) DO UPDATE SET
                name = EXCLUDED.name,
                metadata = CASE
                    WHEN EXCLUDED.detail_fetched_at IS NOT NULL
                      OR stremio_worker_metadata.detail_fetched_at IS NULL
                    THEN EXCLUDED.metadata
                    ELSE stremio_worker_metadata.metadata
                END,
                top_rank = EXCLUDED.top_rank,
                detail_fetched_at = COALESCE(EXCLUDED.detail_fetched_at, stremio_worker_metadata.detail_fetched_at),
                last_seen_at = now(),
                updated_at = now()
            "#,
        )
        .bind(media_type.cinemeta_name)
        .bind(&item.id)
        .bind(&item.name)
        .bind(&item.metadata)
        .bind(item.top_rank)
        .bind(item.has_full_metadata)
        .execute(&mut *transaction)
        .await
        .with_context(|| format!("upserting metadata for {}", item.id))?;

        sqlx::query(
            r#"
            INSERT INTO stremio_worker_rankings
                (source, catalog_id, media_type, provider_item_id, imdb_id, name, rank)
            VALUES ('cinemeta', 'popular', $1, $2, $2, $3, $4)
            "#,
        )
        .bind(media_type.cinemeta_name)
        .bind(&item.id)
        .bind(&item.name)
        .bind(item.top_rank)
        .execute(&mut *transaction)
        .await
        .with_context(|| format!("storing Cinemeta rank for {}", item.id))?;
    }

    if complete {
        sqlx::query(
            "UPDATE stremio_worker_catalog_state SET last_completed_at = now() WHERE media_type = $1",
        )
        .bind(media_type.cinemeta_name)
        .execute(&mut *transaction)
        .await
        .context("updating catalog completion time")?;
    }

    transaction
        .commit()
        .await
        .context("committing metadata transaction")
}
