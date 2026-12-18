-- One row per chunk claim of a first-version upload. See
-- migrations/sqlite/0007_upload_chunk_claim_ids.sql for the semantics.
-- Not in upstream's schema. The foreign key's index on `uploadId` is
-- the one InnoDB creates for it.
CREATE TABLE IF NOT EXISTS upload_chunk_claims (
    `claimId`  VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY,
    `uploadId` BIGINT      NOT NULL,
    CONSTRAINT fk_upload_chunk_claims_upload
        FOREIGN KEY (`uploadId`) REFERENCES uploads(id)
        ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
