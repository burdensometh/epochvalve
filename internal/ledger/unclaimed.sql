-- Frames that arrive before their boot token is registered wait here until the
-- matching boot batch is registered and claims them. Pending frames never touch
-- the acceptance clock, heads, legacy layout or outbox, so read heads and route
-- fences keep reflecting admitted events only.
CREATE TABLE IF NOT EXISTS unclaimed_batches (
    batch_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant text NOT NULL,
    source text NOT NULL,
    fingerprint text NOT NULL,
    frame_count integer NOT NULL CHECK (frame_count BETWEEN 1 AND 50),
    state text NOT NULL DEFAULT 'held' CHECK (state IN ('held', 'admitted', 'rejected')),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    admitted_epoch bigint,
    reject_reason text,
    FOREIGN KEY (tenant, source) REFERENCES devices (tenant, source),
    CHECK ((state = 'admitted') = (admitted_epoch IS NOT NULL)),
    CHECK ((state = 'rejected') = (reject_reason IS NOT NULL))
);

-- Fingerprints are not unique: once a batch is admitted or rejected, the same
-- frames may be submitted again and take the normal admission path. Only held
-- batches dedupe, enforced by this partial index.
CREATE UNIQUE INDEX IF NOT EXISTS unclaimed_held_fingerprint
    ON unclaimed_batches (tenant, source, fingerprint) WHERE state = 'held';

CREATE INDEX IF NOT EXISTS unclaimed_held_by_device
    ON unclaimed_batches (tenant, source, batch_id) WHERE state = 'held';

CREATE TABLE IF NOT EXISTS unclaimed_frames (
    batch_id bigint NOT NULL REFERENCES unclaimed_batches (batch_id) ON DELETE CASCADE,
    position integer NOT NULL CHECK (position >= 0),
    tenant text NOT NULL,
    source text NOT NULL,
    boot text NOT NULL,
    sequence bigint NOT NULL CHECK (sequence >= 0),
    payload jsonb NOT NULL,
    digest text NOT NULL CHECK (length(digest) = 64),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (batch_id, position)
);

-- Two held batches may reuse the same sequence; the index only protects a
-- single batch from repeating a sequence internally.
CREATE UNIQUE INDEX IF NOT EXISTS unclaimed_frame_sequence
    ON unclaimed_frames (batch_id, sequence);

CREATE INDEX IF NOT EXISTS unclaimed_frames_lookup
    ON unclaimed_frames (tenant, source, boot, sequence);
