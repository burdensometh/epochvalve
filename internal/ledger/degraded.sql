-- Cutover boundary certificates.
--
-- A row is written only when a route change approving the target layout has
-- passed contiguous receipt coverage through its frozen fence. The certificate
-- is the durable, independently stored statement of "the complete new-layout
-- history confirmed at cutover". It lives in the target database so that it
-- remains readable while the primary authority is briefly unavailable.
CREATE TABLE IF NOT EXISTS cutover_boundaries (
    change_id text PRIMARY KEY,
    route_revision bigint NOT NULL CHECK (route_revision > 0),
    destination text NOT NULL DEFAULT 'target' CHECK (destination IN ('target')),
    fence bigint NOT NULL CHECK (fence >= 0),
    checked_through bigint NOT NULL CHECK (checked_through >= 0),
    matched_commits bigint NOT NULL CHECK (matched_commits >= 0),
    missing_commits bigint NOT NULL DEFAULT 0 CHECK (missing_commits >= 0),
    wrong_identity bigint NOT NULL DEFAULT 0 CHECK (wrong_identity >= 0),
    confirmed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Append-only journal of reads that were served from a cutover boundary while
-- the primary was unreachable. Every degraded history/current/event query is
-- recorded with the boundary it used and the confirmation outcome, so the
-- boundaries consulted during an outage stay reviewable afterwards (and while
-- the outage lasts, since the journal is stored in the target).
CREATE TABLE IF NOT EXISTS degraded_read_journal (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    request_id text NOT NULL DEFAULT '',
    tenant text NOT NULL DEFAULT '',
    source text NOT NULL DEFAULT '',
    endpoint text NOT NULL CHECK (endpoint IN ('history', 'current', 'event')),
    after_commit bigint NOT NULL DEFAULT 0 CHECK (after_commit >= 0),
    requested_through bigint CHECK (requested_through IS NULL OR requested_through >= 0),
    effective_through bigint NOT NULL DEFAULT 0 CHECK (effective_through >= 0),
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    limit_n integer NOT NULL DEFAULT 0 CHECK (limit_n >= 0),
    boundary_change_id text NOT NULL DEFAULT '',
    boundary_revision bigint NOT NULL DEFAULT 0 CHECK (boundary_revision >= 0),
    boundary_fence bigint NOT NULL DEFAULT 0 CHECK (boundary_fence >= 0),
    outcome text NOT NULL,
    returned_count integer NOT NULL DEFAULT 0 CHECK (returned_count >= 0),
    primary_reachable boolean NOT NULL DEFAULT false,
    detail text NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS degraded_read_journal_recent
    ON degraded_read_journal (id DESC);

CREATE INDEX IF NOT EXISTS degraded_read_journal_device
    ON degraded_read_journal (tenant, source, id DESC);

CREATE INDEX IF NOT EXISTS cutover_boundaries_revision
    ON cutover_boundaries (route_revision DESC);
