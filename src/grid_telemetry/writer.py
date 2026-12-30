"""Copies readings from Kafka to TimescaleDB."""

import asyncio
import logging
import os
import time
from collections.abc import Awaitable, Callable

from prometheus_client import Counter

from grid_telemetry.database import SAVE_SECONDS, Stopping, create_pool, retry_until_available
from grid_telemetry.kafka import commit_batch, create_consumer, parse_message, total_lag
from grid_telemetry.reading import Reading
from grid_telemetry.service import (
    configure_logging,
    heartbeat,
    start_metrics_server,
    stop_on_signal,
)

log = logging.getLogger("writer")

STORED = Counter("grid_readings_stored_total", "Readings written to the database")
REPEATED = Counter("grid_readings_repeated_total", "Readings that were already in the database")

INSERT = """
INSERT INTO readings (site_id, ts, voltage_kv, current_a, frequency_hz,
                      transformer_temp_c, breaker_closed)
SELECT * FROM unnest($1::text[], $2::timestamptz[], $3::float8[], $4::float8[],
                     $5::float8[], $6::float8[], $7::bool[])
ON CONFLICT (site_id, ts) DO NOTHING
"""

Insert = Callable[[list[Reading]], Awaitable[int]]
Commit = Callable[[], Awaitable[None]]


def parse(messages: list) -> list[Reading]:
    return [reading for m in messages if (reading := parse_message(m))]


async def store(
    readings: list[Reading],
    insert: Insert,
    commit: Commit,
    stop: asyncio.Event,
    retry_delay: float = 1.0,
) -> int:
    """Insert first, commit second: a crash in between causes a repeat, not a loss."""
    try:
        inserted = await retry_until_available(lambda: insert(readings), stop, retry_delay)
    except Stopping:
        return 0
    await commit()
    return inserted


async def main() -> None:
    configure_logging()
    start_metrics_server()
    stop = stop_on_signal()
    pool = await create_pool()
    consumer = create_consumer("writer")
    consumer.subscribe([os.getenv("KAFKA_TOPIC", "telemetry")])

    async def insert(readings: list[Reading]) -> int:
        columns = [
            [getattr(r, name) for r in readings]
            for name in ("site_id", "ts", "voltage_kv", "current_a", "frequency_hz",
                         "transformer_temp_c", "breaker_closed")
        ]
        with SAVE_SECONDS.time():
            status = await pool.execute(INSERT, *columns)
        count = int(status.split()[-1])
        STORED.inc(count)
        REPEATED.inc(len(readings) - count)
        return count

    await consumer.start()
    log.info("started")
    received = inserted = 0
    last_report = time.monotonic()
    try:
        while not stop.is_set():
            heartbeat()
            batch = await consumer.getmany(timeout_ms=1000, max_records=5000)
            if batch:
                readings = parse([m for messages in batch.values() for m in messages])
                inserted += await store(
                    readings, insert, lambda: commit_batch(consumer, batch), stop
                )
                received += len(readings)

            if time.monotonic() - last_report >= 5:
                last_report = time.monotonic()
                lag = await total_lag(consumer)
                log.info("received=%d inserted=%d lag=%d", received, inserted, lag)
    finally:
        await consumer.stop()
        await pool.close()
        log.info("stopped received=%d inserted=%d", received, inserted)


if __name__ == "__main__":
    asyncio.run(main())
