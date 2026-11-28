CREATE TABLE IF NOT EXISTS stremio_worker_rankings (
    source TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    media_type TEXT NOT NULL CHECK (media_type IN ('movie', 'series')),
    provider_item_id TEXT NOT NULL,
    imdb_id TEXT,
    name TEXT NOT NULL,
    rank INTEGER NOT NULL CHECK (rank > 0),
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, catalog_id, media_type, provider_item_id)
);

CREATE INDEX IF NOT EXISTS stremio_worker_rankings_lookup_idx
    ON stremio_worker_rankings (media_type, imdb_id, source, catalog_id)
    WHERE imdb_id IS NOT NULL;

