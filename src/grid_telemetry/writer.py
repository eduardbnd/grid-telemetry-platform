"""Copies readings from Kafka to TimescaleDB."""

import asyncio
import logging
import os
import time
from collections.abc import Awaitable, Callable

import asyncpg
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError, IllegalStateError

from grid_telemetry.reading import Reading
from grid_telemetry.service import configure_logging, stop_on_signal

log = logging.getLogger("writer")

INSERT = """
INSERT INTO readings (site_id, ts, voltage_kv, current_a, frequency_hz,
                      transformer_temp_c, breaker_closed)
SELECT * FROM unnest($1::text[], $2::timestamptz[], $3::float8[], $4::float8[],
                     $5::float8[], $6::float8[], $7::bool[])
ON CONFLICT (site_id, ts) DO NOTHING
"""

# Errors that go away when the database comes back. Anything else is a bug and
# must stop the service instead of being retried forever.
DATABASE_UNAVAILABLE = (
    OSError,
    asyncpg.InterfaceError,
    asyncpg.PostgresConnectionError,
    asyncpg.OperatorInterventionError,
    asyncpg.InsufficientResourcesError,
)

Insert = Callable[[list[Reading]], Awaitable[int]]
Commit = Callable[[], Awaitable[None]]


def parse(messages: list) -> list[Reading]:
    readings = []
    for m in messages:
        try:
            readings.append(Reading.from_json(m.value))
        except (ValueError, TypeError, KeyError) as error:
            log.error("skipped bad message partition=%d offset=%d: %r", m.partition, m.offset, error)
    return readings


async def store(
    readings: list[Reading],
    insert: Insert,
    commit: Commit,
    stop: asyncio.Event,
    retry_delay: float = 1.0,
) -> int:
    """Insert first, commit second: a crash in between causes a repeat, not a loss."""
    while True:
        try:
            inserted = await insert(readings)
            break
        except DATABASE_UNAVAILABLE as error:
            if stop.is_set():
                return 0
            log.warning("database unavailable, retrying: %r", error)
            await asyncio.sleep(retry_delay)
    await commit()
    return inserted


async def main() -> None:
    configure_logging()
    stop = stop_on_signal()

    pool = await asyncpg.create_pool(
        os.getenv("DATABASE_URL", "postgresql://grid:grid@localhost:5432/grid"),
        min_size=0,
        max_size=1,
        timeout=5,
        command_timeout=30,
    )
    consumer = AIOKafkaConsumer(
        os.getenv("KAFKA_TOPIC", "telemetry"),
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"),
        group_id="writer",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        # Let the broker collect up to 200 ms of data, so batches are not tiny.
        fetch_min_bytes=64 * 1024,
        fetch_max_wait_ms=200,
    )

    async def insert(readings: list[Reading]) -> int:
        columns = [
            [getattr(r, name) for r in readings]
            for name in ("site_id", "ts", "voltage_kv", "current_a", "frequency_hz",
                         "transformer_temp_c", "breaker_closed")
        ]
        status = await pool.execute(INSERT, *columns)
        return int(status.split()[-1])

    await consumer.start()
    log.info("started")
    received = inserted = 0
    last_report = time.monotonic()
    try:
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=1000, max_records=5000)
            if batch:
                offsets = {tp: messages[-1].offset + 1 for tp, messages in batch.items()}
                readings = parse([m for messages in batch.values() for m in messages])

                async def commit() -> None:
                    try:
                        await consumer.commit(offsets)
                    except (CommitFailedError, IllegalStateError):
                        # Another writer took over these partitions. It will read the
                        # batch again, and the primary key will drop the repeats.
                        log.warning("partitions were reassigned before the commit")

                inserted += await store(readings, insert, commit, stop)
                received += len(readings)

            if time.monotonic() - last_report >= 5:
                last_report = time.monotonic()
                lag = 0
                for tp in consumer.assignment():
                    lag += (consumer.highwater(tp) or 0) - await consumer.position(tp)
                log.info("received=%d inserted=%d lag=%d", received, inserted, max(lag, 0))
    finally:
        await consumer.stop()
        await pool.close()
        log.info("stopped received=%d inserted=%d", received, inserted)


if __name__ == "__main__":
    asyncio.run(main())
