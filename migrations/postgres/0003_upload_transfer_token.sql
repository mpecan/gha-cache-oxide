-- Unguessable upload transfer addresses and task binding (Eventemper
-- spec, `TransferAddresses` and `TheCacheTokenCarriesTheScope`).
-- See migrations/sqlite/0003_upload_transfer_token.sql for the column
-- semantics. Not in upstream's schema; upstream ignores the extra
-- columns.
ALTER TABLE uploads ADD COLUMN "transferToken" TEXT;
ALTER TABLE uploads ADD COLUMN "taskId" BIGINT;

CREATE UNIQUE INDEX idx_uploads_transferToken ON uploads("transferToken");
