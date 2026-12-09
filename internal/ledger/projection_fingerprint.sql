-- Fingerprint-aware projection receipts and queryable delivery rejections.
-- A receipt row created from a legacy reference-only message keeps
-- content_fingerprint NULL until a fingerprint-bearing message for the same
-- event is verified; the marker can only advance, never be overwritten or
-- cleared by a later observation.

ALTER TABLE projection_receipts
    ADD COLUMN IF NOT EXISTS content_fingerprint text;

ALTER TABLE projection_receipts
    DROP CONSTRAINT IF EXISTS projection_receipts_fingerprint_shape;
ALTER TABLE projection_receipts
    ADD CONSTRAINT projection_receipts_fingerprint_shape
    CHECK (content_fingerprint IS NULL OR length(content_fingerprint) = 64);

ALTER TABLE delivery_rejections
    ADD COLUMN IF NOT EXISTS commit_no bigint;

ALTER TABLE delivery_rejections
    DROP CONSTRAINT IF EXISTS delivery_rejections_commit_shape;
ALTER TABLE delivery_rejections
    ADD CONSTRAINT delivery_rejections_commit_shape
    CHECK (commit_no IS NULL OR commit_no > 0);

CREATE INDEX IF NOT EXISTS delivery_rejections_by_commit
    ON delivery_rejections (commit_no, last_seen DESC)
    WHERE commit_no IS NOT NULL;
