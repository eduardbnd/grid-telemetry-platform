CREATE TABLE incidents (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    site_id    text        NOT NULL,
    kind       text        NOT NULL,
    value      double precision,
    started_at timestamptz NOT NULL, -- when the readings went bad
    opened_at  timestamptz NOT NULL, -- when they had been bad for long enough
    closed_at  timestamptz,
    opened_notified_at timestamptz, -- set by Notifier after Telegram accepted the message
    closed_notified_at timestamptz,
    UNIQUE (site_id, kind, started_at)
);

-- A substation can have only one open incident of each kind.
CREATE UNIQUE INDEX incidents_one_open ON incidents (site_id, kind) WHERE closed_at IS NULL;

CREATE INDEX incidents_to_notify ON incidents (id)
WHERE opened_notified_at IS NULL OR (closed_at IS NOT NULL AND closed_notified_at IS NULL);

-- What Detector must remember to continue after a restart.
CREATE TABLE detector_state (
    site_id         text        PRIMARY KEY,
    kafka_partition integer     NOT NULL,
    last_ts         timestamptz NOT NULL,
    last_arrival    timestamptz NOT NULL,
    pending         jsonb       NOT NULL -- rule -> time when it was first violated
);

CREATE INDEX detector_state_partition ON detector_state (kafka_partition);
