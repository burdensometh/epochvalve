CREATE TABLE IF NOT EXISTS acceptance_clock (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    last_commit bigint NOT NULL CHECK (last_commit >= 0)
);
INSERT INTO acceptance_clock (singleton, last_commit) VALUES (true, 0) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS admissions (
    commit_no bigint PRIMARY KEY CHECK (commit_no > 0),
    event_id text UNIQUE NOT NULL,
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL,
    sequence bigint NOT NULL CHECK (sequence >= 0),
    boot text NOT NULL,
    payload jsonb NOT NULL,
    digest text NOT NULL CHECK (length(digest) = 64),
    route_revision bigint NOT NULL CHECK (route_revision >= 1),
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant, source, epoch, sequence),
    FOREIGN KEY (tenant, source, epoch) REFERENCES device_epochs (tenant, source, epoch)
);

CREATE TABLE IF NOT EXISTS legacy_frames (
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL,
    sequence bigint NOT NULL,
    commit_no bigint UNIQUE NOT NULL REFERENCES admissions (commit_no),
    event_id text UNIQUE NOT NULL,
    body_kind text NOT NULL,
    observed_at text NOT NULL,
    reading bigint NOT NULL,
    units text NOT NULL,
    tags jsonb NOT NULL,
    message text NOT NULL,
    PRIMARY KEY (tenant, source, epoch, sequence)
);

CREATE TABLE IF NOT EXISTS accepted_heads (
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL,
    sequence bigint NOT NULL,
    commit_no bigint NOT NULL REFERENCES admissions (commit_no),
    PRIMARY KEY (tenant, source),
    FOREIGN KEY (tenant, source, epoch) REFERENCES device_epochs (tenant, source, epoch)
);

CREATE TABLE IF NOT EXISTS publish_outbox (
    commit_no bigint PRIMARY KEY REFERENCES admissions(commit_no),
    state text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready', 'leased', 'published')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    deadline timestamptz,
    holder text,
    last_error text,
    published_at timestamptz,
    CHECK ((state = 'leased') = (holder IS NOT NULL AND deadline IS NOT NULL)),
    CHECK ((state = 'published') = (published_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS outbox_ready
    ON publish_outbox (available_at, commit_no) WHERE state = 'ready';
CREATE INDEX IF NOT EXISTS outbox_expiring
    ON publish_outbox (deadline, commit_no) WHERE state = 'leased';
CREATE INDEX IF NOT EXISTS admissions_by_revision
    ON admissions (route_revision, commit_no);
