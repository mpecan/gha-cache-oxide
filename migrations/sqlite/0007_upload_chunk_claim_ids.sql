-- One row per chunk claim of a first-version upload (`eventemper`
-- profile; see 0006_upload_chunk_claims.sql for the claims), so a
-- claim is released exactly once.
--
-- A chunk PATCH makes a random `claimId` before it claims the upload.
-- Taking the claim raises `uploads.chunksInFlight` and inserts this
-- row in one transaction; releasing it deletes this row and, only if
-- the row was there, lowers `chunksInFlight` in one transaction. So a
-- release that is retried (its first attempt committed but was
-- reported as failed), or a release after a take whose outcome was
-- lost, never lowers the count for another chunk's claim, and a take
-- reported as failed can be released safely whether or not it landed.
-- A commit still keys on `chunksInFlight` alone.
--
-- `uploadId`: ON DELETE CASCADE, so removing an upload (commit,
-- abandonment, cleanup) removes its claims. Not in upstream's schema.
CREATE TABLE IF NOT EXISTS upload_chunk_claims (
    claimId  TEXT   PRIMARY KEY,
    uploadId BIGINT NOT NULL REFERENCES uploads(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_upload_chunk_claims_uploadId ON upload_chunk_claims(uploadId);
