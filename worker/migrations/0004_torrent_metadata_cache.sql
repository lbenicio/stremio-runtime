CREATE TABLE IF NOT EXISTS torrent_metadata (
    info_hash BYTEA PRIMARY KEY,
    name TEXT NOT NULL,
    file_count INTEGER NOT NULL,
    source TEXT NOT NULL,
    info_dict BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
