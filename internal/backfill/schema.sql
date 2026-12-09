-- Durable confirmation history for target -> legacy backfill runs.
-- A request is one selected scope. Items are append-only per (request, commit);
-- re-running the same request id never updates or deletes its confirmations.
CREATE TABLE IF NOT EXISTS backfill_requests (
    request_id text PRIMARY KEY,
    after_commit bigint NOT NULL CHECK (after_commit >= 0),
    through_commit bigint NOT NULL CHECK (through_commit > after_commit),
    tenant text NOT NULL DEFAULT '',
    source text NOT NULL DEFAULT '',
    reason text NOT NULL,
    apply boolean NOT NULL,
    scope_digest text NOT NULL CHECK (length(scope_digest) = 64),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS backfill_items (
    request_id text NOT NULL REFERENCES backfill_requests (request_id),
    commit_no bigint NOT NULL CHECK (commit_no > 0),
    event_id text NOT NULL,
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL,
    sequence bigint NOT NULL,
    outcome text NOT NULL CHECK (outcome IN (
        'restored',
        'already_matched',
        'conflict',
        'skipped'
    )),
    restored_parts text NOT NULL DEFAULT '',
    source_digest text NOT NULL DEFAULT '',
    existing_digest text NOT NULL DEFAULT '',
    existing_commit bigint NOT NULL DEFAULT 0,
    detail text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (request_id, commit_no)
);

CREATE INDEX IF NOT EXISTS backfill_items_request_outcome
    ON backfill_items (request_id, outcome);
