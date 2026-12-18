-- Unguessable upload transfer addresses and task binding (Eventemper
-- spec, `TransferAddresses` and `TheCacheTokenCarriesTheScope`).
-- See migrations/sqlite/0003_upload_transfer_token.sql for the column
-- semantics. Not in upstream's schema; upstream ignores the extra
-- columns.
--
-- `transferToken` is a binary-collated VARCHAR so the lookup compares
-- byte for byte (the default utf8mb4 collation folds letter case) and
-- the unique index needs no prefix length.
ALTER TABLE uploads
    ADD COLUMN `transferToken` VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    ADD COLUMN `taskId` BIGINT NULL;

CREATE UNIQUE INDEX idx_uploads_transferToken ON uploads(`transferToken`);
