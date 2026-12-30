"""Reads the telemetry stream and records incidents in the database."""

import asyncio
import json
import logging
import os
import time
from datetime import UTC, datetime

import asyncpg
from aiokafka import ConsumerRebalanceListener
from prometheus_client import Counter

from grid_telemetry.database import SAVE_SECONDS, Stopping, create_pool, retry_until_available
from grid_telemetry.kafka import commit_batch, create_consumer, parse_message, total_lag
from grid_telemetry.rules import Closed, Detector, Event, Opened, SiteState
from grid_telemetry.service import (
    configure_logging,
    heartbeat,
    start_metrics_server,
    stop_on_signal,
)

log = logging.getLogger("detector")

CHECKED = Counter("grid_readings_checked_total", "Readings checked against the rules")
INCIDENTS = Counter("grid_incidents_total", "Incidents by kind and action", ["kind", "action"])

OPEN_INCIDENT = """
INSERT INTO incidents (site_id, kind, value, started_at, opened_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT DO NOTHING
"""

CLOSE_INCIDENT = """
UPDATE incidents SET closed_at = $3
WHERE site_id = $1 AND kind = $2 AND closed_at IS NULL
"""

SAVE_STATE = """
INSERT INTO detector_state (site_id, kafka_partition, last_ts, last_arrival, pending)
SELECT site_id, kafka_partition, last_ts, last_arrival, pending::jsonb
FROM unnest($1::text[], $2::int[], $3::timestamptz[], $4::timestamptz[], $5::text[])
     AS s (site_id, kafka_partition, last_ts, last_arrival, pending)
ON CONFLICT (site_id) DO UPDATE
SET kafka_partition = EXCLUDED.kafka_partition, last_ts = EXCLUDED.last_ts,
    last_arrival = EXCLUDED.last_arrival, pending = EXCLUDED.pending
WHERE detector_state.last_ts < EXCLUDED.last_ts
"""

LOAD_STATE = """
SELECT s.*, array(
    SELECT kind FROM incidents i WHERE i.site_id = s.site_id AND i.closed_at IS NULL
) AS open
FROM detector_state s
WHERE kafka_partition = ANY($1::int[])
"""


async def load_state(pool: asyncpg.Pool, partitions: list[int]) -> list[SiteState]:
    return [
        SiteState(
            site_id=row["site_id"],
            partition=row["kafka_partition"],
            last_ts=row["last_ts"],
            last_arrival=row["last_arrival"],
            pending={k: datetime.fromisoformat(v) for k, v in json.loads(row["pending"]).items()},
            open=set(row["open"]),
        )
        for row in await pool.fetch(LOAD_STATE, partitions)
    ]


async def save(pool: asyncpg.Pool, events: list[Event], states: list[SiteState]) -> None:
    """Save incidents and state in one transaction, so they can never disagree."""
    with SAVE_SECONDS.time():
        await _save(pool, events, states)


async def _save(pool: asyncpg.Pool, events: list[Event], states: list[SiteState]) -> None:
    async with pool.acquire() as connection, connection.transaction():
        for event in events:
            match event:
                case Opened(site_id, kind, started_at, opened_at, value):
                    await connection.execute(
                        OPEN_INCIDENT, site_id, kind, value, started_at, opened_at
                    )
                case Closed(site_id, kind, closed_at):
                    await connection.execute(CLOSE_INCIDENT, site_id, kind, closed_at)
        await connection.execute(
            SAVE_STATE,
            [s.site_id for s in states],
            [s.partition for s in states],
            [s.last_ts for s in states],
            [s.last_arrival for s in states],
            [json.dumps({k: v.isoformat() for k, v in s.pending.items()}) for s in states],
        )


class Ownership(ConsumerRebalanceListener):
    """Tracks which partitions belong to this pod.

    The lock makes a rebalance wait until the current batch is saved. Otherwise
    the next owner could load state that is about to change.
    """

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.partitions: set = set()
        self.state_loaded = False

    async def on_partitions_revoked(self, revoked) -> None:
        async with self.lock:
            self.partitions = set()

    async def on_partitions_assigned(self, assigned) -> None:
        self.partitions = set(assigned)
        self.state_loaded = False
        log.info("assigned partitions=%s", sorted(tp.partition for tp in assigned))


async def main() -> None:
    configure_logging()
    start_metrics_server()
    stop = stop_on_signal()
    pool = await create_pool()
    detector = Detector()
    ownership = Ownership()
    consumer = create_consumer("detector")
    consumer.subscribe([os.getenv("KAFKA_TOPIC", "telemetry")], listener=ownership)

    async def process(batch: dict) -> int:
        if not ownership.state_loaded:
            partitions = [tp.partition for tp in ownership.partitions]
            detector.restore(
                await retry_until_available(lambda: load_state(pool, partitions), stop)
            )
            ownership.state_loaded = True

        events: list[Event] = []
        changed: dict[str, SiteState] = {}
        count = 0
        for tp, messages in batch.items():
            for message in messages:
                if reading := parse_message(message):
                    arrived_at = datetime.fromtimestamp(message.timestamp / 1000, UTC)
                    state, new_events = detector.handle(tp.partition, arrived_at, reading)
                    changed[state.site_id] = state
                    events += new_events
                    count += 1
            events += detector.check_silence(tp.partition)

        await retry_until_available(lambda: save(pool, events, list(changed.values())), stop)
        for event in events:
            action = "opened" if isinstance(event, Opened) else "closed"
            log.info("%s %s on %s", action, event.kind, event.site_id)
            INCIDENTS.labels(event.kind, action).inc()
        CHECKED.inc(count)
        await commit_batch(consumer, batch)
        return count

    await consumer.start()
    log.info("started")
    received = 0
    last_report = time.monotonic()
    try:
        while not stop.is_set():
            heartbeat()
            batch = await consumer.getmany(timeout_ms=1000, max_records=5000)
            async with ownership.lock:
                batch = {tp: m for tp, m in batch.items() if tp in ownership.partitions}
                if batch:
                    received += await process(batch)

            if time.monotonic() - last_report >= 5:
                last_report = time.monotonic()
                log.info("received=%d lag=%d", received, await total_lag(consumer))
    except Stopping:
        pass  # Nothing was committed, so the batch will be read again.
    finally:
        await consumer.stop()
        await pool.close()
        log.info("stopped received=%d", received)


if __name__ == "__main__":
    asyncio.run(main())
