-- Unguessable upload transfer addresses and task binding (Eventemper
-- spec, `TransferAddresses` and `TheCacheTokenCarriesTheScope`).
--
-- `transferToken`: 32 lowercase hex characters (128 bits from a
-- CSPRNG), minted for every new reservation. The `eventemper` profile
-- names it in `signed_upload_url` instead of the numeric `id`; the
-- `github` profile keeps the numeric address (upstream parity). NULL
-- only on rows reserved before this migration.
--
-- `taskId`: the cache token's `task_id` of the reserving task. Only
-- that task may finalise the upload in the `eventemper` profile. NULL
-- in the `github` profile, which has no task.
--
-- Not in upstream's schema; upstream ignores the extra columns.
ALTER TABLE uploads ADD COLUMN transferToken TEXT;
ALTER TABLE uploads ADD COLUMN taskId BIGINT;

CREATE UNIQUE INDEX idx_uploads_transferToken ON uploads(transferToken);
