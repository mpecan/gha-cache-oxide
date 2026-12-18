-- One row per chunk claim of a first-version upload. See
-- migrations/sqlite/0007_upload_chunk_claim_ids.sql for the semantics.
-- Not in upstream's schema.
CREATE TABLE IF NOT EXISTS upload_chunk_claims (
    "claimId"  TEXT   PRIMARY KEY,
    "uploadId" BIGINT NOT NULL REFERENCES uploads(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS "idx_upload_chunk_claims_uploadId" ON upload_chunk_claims("uploadId");
