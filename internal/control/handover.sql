-- A handover manifest freezes the target receipts that an approval covered
-- at the acceptance fence it froze. Rows are append-only once written so a
-- manifest stays verifiable after later admissions and route rollbacks.
CREATE TABLE IF NOT EXISTS handover_manifests (
    change_id text PRIMARY KEY REFERENCES route_changes (change_id),
    fence bigint NOT NULL CHECK (fence >= 0),
    revision bigint NOT NULL CHECK (revision > 0),
    segment_size integer NOT NULL CHECK (segment_size > 0),
    receipt_count bigint NOT NULL CHECK (receipt_count >= 0),
    total_segments integer NOT NULL CHECK (total_segments >= 0),
    verified_segments integer NOT NULL DEFAULT 0 CHECK (verified_segments >= 0),
    verified_through bigint NOT NULL DEFAULT 0 CHECK (verified_through >= 0),
    delivery_digest text CHECK (delivery_digest IS NULL OR length(delivery_digest) = 64),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    CHECK (verified_segments <= total_segments),
    CHECK (verified_through <= receipt_count),
    CHECK ((receipt_count = 0) = (total_segments = 0)),
    CHECK (completed_at IS NULL OR verified_segments = total_segments)
);

CREATE TABLE IF NOT EXISTS handover_receipts (
    change_id text NOT NULL REFERENCES handover_manifests (change_id),
    position bigint NOT NULL CHECK (position >= 0),
    commit_no bigint NOT NULL CHECK (commit_no > 0),
    event_id text NOT NULL,
    PRIMARY KEY (change_id, position),
    UNIQUE (change_id, commit_no)
);

CREATE TABLE IF NOT EXISTS handover_confirmations (
    change_id text NOT NULL REFERENCES handover_manifests (change_id),
    request_id text NOT NULL,
    segment_no integer NOT NULL CHECK (segment_no >= 0),
    digest text NOT NULL CHECK (length(digest) = 64),
    applied boolean NOT NULL,
    verified_segments_after integer NOT NULL CHECK (verified_segments_after >= 0),
    confirmed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (change_id, request_id)
);
