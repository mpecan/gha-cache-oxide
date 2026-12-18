-- Per-lookup download addresses (Eventemper spec, `TransferAddresses`).
-- See migrations/sqlite/0005_download_grants.sql for the semantics.
-- Not in upstream's schema.
CREATE TABLE IF NOT EXISTS download_grants (
    token          TEXT   PRIMARY KEY,
    "cacheEntryId" TEXT   NOT NULL REFERENCES cache_entries(id) ON DELETE CASCADE,
    "locationId"   TEXT   NOT NULL,
    "expiresAt"    BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_download_grants_cacheEntryId ON download_grants("cacheEntryId");
CREATE INDEX IF NOT EXISTS idx_download_grants_expiresAt    ON download_grants("expiresAt");
