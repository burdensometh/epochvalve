CREATE TABLE IF NOT EXISTS projected_frames (
    event_id text PRIMARY KEY,
    commit_no bigint UNIQUE NOT NULL CHECK (commit_no > 0),
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    sequence bigint NOT NULL CHECK (sequence >= 0),
    boot text NOT NULL,
    body jsonb NOT NULL,
    digest text NOT NULL CHECK (length(digest) = 64),
    route_revision bigint NOT NULL,
    accepted_at timestamptz NOT NULL,
    projected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant, source, epoch, sequence)
);

CREATE TABLE IF NOT EXISTS projected_heads (
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL,
    sequence bigint NOT NULL,
    event_id text NOT NULL REFERENCES projected_frames (event_id),
    PRIMARY KEY (tenant, source)
);

CREATE TABLE IF NOT EXISTS projection_receipts (
    commit_no bigint PRIMARY KEY CHECK (commit_no > 0),
    event_id text UNIQUE NOT NULL REFERENCES projected_frames (event_id),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS delivery_rejections (
    fingerprint text PRIMARY KEY,
    message_id text NOT NULL,
    reason text NOT NULL,
    occurrences integer NOT NULL DEFAULT 1,
    first_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS delivery_rejections_recent
    ON delivery_rejections (last_seen DESC, fingerprint);
