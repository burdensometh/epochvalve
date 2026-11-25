CREATE TABLE IF NOT EXISTS replay_requests (
    request_id text PRIMARY KEY,
    after_commit bigint NOT NULL,
    through_commit bigint NOT NULL,
    reason text NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (after_commit >= 0 AND through_commit >= after_commit)
);

CREATE TABLE IF NOT EXISTS replay_actions (
    request_id text NOT NULL REFERENCES replay_requests (request_id),
    commit_no bigint NOT NULL REFERENCES publish_outbox (commit_no),
    original_attempt integer NOT NULL,
    original_published_at timestamptz NOT NULL,
    scheduled_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (request_id, commit_no)
);
