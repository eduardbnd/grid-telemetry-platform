CREATE EXTENSION IF NOT EXISTS timescaledb;

-- A hypertable looks like one table but is stored as one-hour chunks.
CREATE TABLE readings (
    site_id            text             NOT NULL,
    ts                 timestamptz      NOT NULL,
    voltage_kv         double precision NOT NULL,
    current_a          double precision NOT NULL,
    frequency_hz       double precision NOT NULL,
    transformer_temp_c double precision NOT NULL,
    breaker_closed     boolean          NOT NULL,
    PRIMARY KEY (site_id, ts)
) WITH (
    tsdb.hypertable,
    tsdb.partition_column = 'ts',
    tsdb.chunk_interval = '1 hour',
    tsdb.segmentby = 'site_id',
    tsdb.orderby = 'ts DESC'
);

SELECT add_retention_policy('readings', INTERVAL '2 days');
