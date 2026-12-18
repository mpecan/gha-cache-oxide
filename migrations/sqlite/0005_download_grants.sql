-- Per-lookup download addresses (Eventemper spec, `TransferAddresses`,
-- as amended by the maintainer answers of 2026-12-18, Q4).
--
-- Every lookup that hands out a download address in the `eventemper`
-- profile (`GetCacheEntryDownloadURL`'s `signed_download_url`, the
-- first version's `archiveLocation`) inserts one grant:
--
-- `token`: 32 lowercase hex characters (128 bits from a CSPRNG), the
-- id the address names and the transfer's only credential.
-- `cacheEntryId`: the entry the address serves. ON DELETE CASCADE, so
-- removing an entry (cleanup passes, management API, the download
-- path's purge, or a storage location delete cascading to its entry)
-- kills its addresses; saving again keeps the entry's id, so the
-- commit deletes the entry's grants explicitly (`upsert_cache_entry`).
-- `locationId`: the storage location the entry pointed at when the
-- grant was minted. The address works only while the entry still
-- points there, so a save-again (which repoints the entry at a new
-- location) kills every older address whatever the interleaving: a
-- grant minted while the save was in flight, which the save's delete
-- cannot see, still names the replaced location. No foreign key: the
-- join through `cache_entries` already decides.
-- `expiresAt`: ms since epoch, the lookup's time plus
-- DOWNLOAD_TTL_SECONDS. The address works while `expiresAt` is after
-- now; `cleanup:uploads` reaps expired rows.
--
-- The table lives in the database, not in process memory, so an
-- address works across restarts and across replicas sharing it. The
-- `github` profile never writes it: its address names the entry id, as
-- upstream's does. Not in upstream's schema.
CREATE TABLE IF NOT EXISTS download_grants (
    token        TEXT   PRIMARY KEY,
    cacheEntryId TEXT   NOT NULL REFERENCES cache_entries(id) ON DELETE CASCADE,
    locationId   TEXT   NOT NULL,
    expiresAt    BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_download_grants_cacheEntryId ON download_grants(cacheEntryId);
CREATE INDEX IF NOT EXISTS idx_download_grants_expiresAt    ON download_grants(expiresAt);
