CREATE TABLE IF NOT EXISTS route_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    revision bigint NOT NULL CHECK (revision > 0),
    mode text NOT NULL CHECK (mode IN ('legacy', 'target')),
    fence bigint NOT NULL CHECK (fence >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO route_state(singleton, revision, mode, fence) VALUES (true, 1, 'legacy', 0)
    ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS route_changes (
    change_id text PRIMARY KEY,
    requested_revision bigint NOT NULL,
    source_mode text NOT NULL CHECK (source_mode IN ('legacy', 'target')),
    destination text NOT NULL CHECK (destination IN ('legacy', 'target')),
    fence bigint NOT NULL CHECK (fence >= 0),
    reason text NOT NULL,
    state text NOT NULL CHECK (state IN ('pending', 'approved', 'cancelled')),
    result_revision bigint,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at timestamptz,
    CHECK (source_mode <> destination),
    CHECK ((state = 'approved') = (result_revision IS NOT NULL)),
    CHECK ((state <> 'pending') = (resolved_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS one_pending_route_change
    ON route_changes ((state)) WHERE state='pending';

CREATE TABLE IF NOT EXISTS route_revisions (
    revision bigint PRIMARY KEY,
    mode text NOT NULL CHECK (mode IN ('legacy', 'target')),
    fence bigint NOT NULL CHECK (fence >= 0),
    change_id text REFERENCES route_changes (change_id),
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO route_revisions(revision, mode, fence)
    VALUES (1, 'legacy', 0) ON CONFLICT DO NOTHING;
