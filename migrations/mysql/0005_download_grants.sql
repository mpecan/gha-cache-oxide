-- Per-lookup download addresses (Eventemper spec, `TransferAddresses`).
-- See migrations/sqlite/0005_download_grants.sql for the semantics.
-- Not in upstream's schema.
--
-- `token` is binary-collated so the lookup compares byte for byte, as
-- `uploads.transferToken` does. `cacheEntryId` and `locationId` keep
-- the table default (utf8mb4 and its default collation, as
-- `cache_entries` gets from 0001): a foreign key's character columns
-- must share charset and collation with the column they reference, and
-- the resolve query compares `locationId` with `cache_entries`'.
-- A `cache_entries` table created by upstream's server under another
-- database collation would make this migration fail at startup (error
-- 3780); convert that table (`ALTER TABLE cache_entries CONVERT TO
-- CHARACTER SET utf8mb4`) before upgrading.
CREATE TABLE IF NOT EXISTS download_grants (
    token          VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY,
    `cacheEntryId` VARCHAR(36) NOT NULL,
    `locationId`   VARCHAR(36) NOT NULL,
    `expiresAt`    BIGINT      NOT NULL,
    CONSTRAINT fk_download_grants_entry
        FOREIGN KEY (`cacheEntryId`) REFERENCES cache_entries(id)
        ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX idx_download_grants_expiresAt ON download_grants(`expiresAt`);
