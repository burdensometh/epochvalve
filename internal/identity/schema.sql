CREATE TABLE IF NOT EXISTS devices (
    tenant text NOT NULL,
    source text NOT NULL,
    active_epoch bigint NOT NULL CHECK (active_epoch >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant, source)
);

CREATE TABLE IF NOT EXISTS device_epochs (
    tenant text NOT NULL,
    source text NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    boot text NOT NULL,
    previous_epoch bigint NOT NULL CHECK (previous_epoch = epoch - 1),
    agent text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retired_at timestamptz,
    PRIMARY KEY (tenant, source, epoch),
    UNIQUE (tenant, source, boot),
    FOREIGN KEY (tenant, source) REFERENCES devices (tenant, source)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_open_epoch
    ON device_epochs (tenant, source) WHERE retired_at IS NULL;
