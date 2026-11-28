CREATE TABLE IF NOT EXISTS stremio_worker_catalog_state (
    media_type TEXT PRIMARY KEY CHECK (media_type IN ('movie', 'series')),
    last_completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS stremio_worker_metadata (
    media_type TEXT NOT NULL CHECK (media_type IN ('movie', 'series')),
    imdb_id TEXT NOT NULL,
    name TEXT NOT NULL,
    metadata JSONB NOT NULL,
    top_rank INTEGER,
    detail_fetched_at TIMESTAMPTZ,
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (media_type, imdb_id)
);

CREATE INDEX IF NOT EXISTS stremio_worker_metadata_top_rank_idx
    ON stremio_worker_metadata (media_type, top_rank)
    WHERE top_rank IS NOT NULL;

