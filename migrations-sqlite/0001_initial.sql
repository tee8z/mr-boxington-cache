CREATE TABLE IF NOT EXISTS action_results (
    namespace TEXT NOT NULL,
    algorithm TEXT NOT NULL CHECK (algorithm IN ('blake3', 'sha256')),
    hash TEXT NOT NULL,
    size INTEGER NOT NULL CHECK (size >= 0),
    result TEXT NOT NULL CHECK (json_valid(result)),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (namespace, algorithm, hash, size)
);

CREATE TABLE IF NOT EXISTS namespace_blobs (
    namespace TEXT NOT NULL,
    algorithm TEXT NOT NULL CHECK (algorithm IN ('blake3', 'sha256')),
    hash TEXT NOT NULL,
    size INTEGER NOT NULL CHECK (size >= 0),
    created_at INTEGER NOT NULL,
    last_accessed_at INTEGER NOT NULL,
    PRIMARY KEY (namespace, algorithm, hash, size)
);

CREATE INDEX IF NOT EXISTS idx_namespace_blobs_created_at
    ON namespace_blobs (created_at);

CREATE TABLE IF NOT EXISTS action_manifests (
    namespace TEXT NOT NULL,
    algorithm TEXT NOT NULL CHECK (algorithm = 'blake3'),
    hash TEXT NOT NULL,
    size INTEGER NOT NULL CHECK (size >= 0),
    etag TEXT NOT NULL,
    manifest TEXT NOT NULL CHECK (json_valid(manifest)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (namespace, algorithm, hash, size)
);

CREATE INDEX IF NOT EXISTS idx_action_manifests_updated_at
    ON action_manifests (updated_at);
