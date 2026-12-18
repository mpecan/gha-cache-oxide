-- The archive size a first-version reservation declared (Eventemper
-- spec, `V1Calls`). See migrations/sqlite/0004_upload_cache_size.sql
-- for the column semantics. Not in upstream's schema.
ALTER TABLE uploads ADD COLUMN `cacheSize` BIGINT NULL;
