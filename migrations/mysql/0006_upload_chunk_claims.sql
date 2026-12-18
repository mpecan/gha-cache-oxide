-- Chunk claims of first-version uploads. See
-- migrations/sqlite/0006_upload_chunk_claims.sql for the semantics.
-- Not in upstream's schema.
ALTER TABLE uploads ADD COLUMN `chunksInFlight` INT NOT NULL DEFAULT 0;
ALTER TABLE uploads ADD COLUMN `commitStartedAt` BIGINT NULL;
