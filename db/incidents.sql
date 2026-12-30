CREATE TABLE incidents (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    site_id    text        NOT NULL,
    kind       text        NOT NULL,
    value      double precision,
    started_at timestamptz NOT NULL, -- when the readings went bad
    opened_at  timestamptz NOT NULL, -- when they had been bad for long enough
    closed_at  timestamptz,
    UNIQUE (site_id, kind, started_at)
);

-- A substation can have only one open incident of each kind.
CREATE UNIQUE INDEX incidents_one_open ON incidents (site_id, kind) WHERE closed_at IS NULL;

-- What Detector must remember to continue after a restart.
CREATE TABLE detector_state (
    site_id         text        PRIMARY KEY,
    kafka_partition integer     NOT NULL,
    last_ts         timestamptz NOT NULL,
    last_arrival    timestamptz NOT NULL,
    pending         jsonb       NOT NULL -- rule -> time when it was first violated
);

CREATE INDEX detector_state_partition ON detector_state (kafka_partition);
