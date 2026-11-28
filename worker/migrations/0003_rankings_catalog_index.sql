CREATE INDEX IF NOT EXISTS stremio_worker_rankings_catalog_order_idx
    ON stremio_worker_rankings (source, catalog_id, media_type, rank);

