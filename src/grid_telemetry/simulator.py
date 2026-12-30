"""Simulates many substations and sends their readings to Kafka."""

import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Counter

from grid_telemetry.fault import COMMANDS_TOPIC
from grid_telemetry.reading import Reading
from grid_telemetry.service import (
    configure_logging,
    heartbeat,
    start_metrics_server,
    stop_on_signal,
)
from grid_telemetry.substation import FAULTS, Substation

log = logging.getLogger("simulator")

SENT = Counter("grid_readings_sent_total", "Readings confirmed by Kafka")
SEND_RETRIES = Counter("grid_send_retries_total", "Readings that had to be sent again")

Send = Callable[[Reading], Awaitable[None]]


class Stats:
    def __init__(self) -> None:
        self.acked = 0
        self.retries = 0


async def send_until_acked(
    send: Send, reading: Reading, stats: Stats, stop: asyncio.Event, retry_delay: float = 1.0
) -> None:
    while True:
        try:
            await send(reading)
            stats.acked += 1
            SENT.inc()
            return
        except KafkaError:
            if stop.is_set():
                return
            stats.retries += 1
            SEND_RETRIES.inc()
            await asyncio.sleep(retry_delay)


async def run_substation(
    substation: Substation,
    first_ts: datetime,
    interval: timedelta,
    send: Send,
    stats: Stats,
    stop: asyncio.Event,
) -> None:
    ts = first_ts
    while not stop.is_set():
        # After an outage this delay is negative, so missed readings go out at once
        # with their original timestamps.
        delay = (ts - datetime.now(UTC)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        if reading := substation.read(ts):
            await send_until_acked(send, reading, stats, stop)
        ts += interval


async def listen_for_faults(consumer: AIOKafkaConsumer, substations: dict[str, Substation]) -> None:
    async for message in consumer:
        try:
            command = json.loads(message.value)
            substation = substations[command["site_id"]]
            seconds = command["seconds"]
            if command["fault"] not in FAULTS:
                raise ValueError(command["fault"])
            until = datetime.now(UTC) + timedelta(seconds=seconds)
        except (ValueError, TypeError, KeyError) as error:
            log.error("ignored bad command: %r", error)
            continue
        substation.inject(command["fault"], until)
        log.info("fault %s on %s for %ss", command["fault"], substation.site_id, seconds)


async def report(stats: Stats, period: float = 5.0) -> None:
    previous = 0
    while True:
        heartbeat()
        await asyncio.sleep(period)
        rate = (stats.acked - previous) / period
        previous = stats.acked
        log.info("acked=%d rate=%.0f/s retries=%d", stats.acked, rate, stats.retries)


async def main() -> None:
    configure_logging()
    start_metrics_server()
    stop = stop_on_signal()

    sites = int(os.getenv("SITES", "1000"))
    interval = timedelta(seconds=float(os.getenv("INTERVAL_SECONDS", "1")))
    topic = os.getenv("KAFKA_TOPIC", "telemetry")

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    substations = [Substation(n + 1) for n in range(sites)]

    commands = AIOKafkaConsumer(COMMANDS_TOPIC, bootstrap_servers=bootstrap)
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        linger_ms=20,
        request_timeout_ms=10_000,
    )

    async def send(reading: Reading) -> None:
        await producer.send_and_wait(topic, reading.to_json(), key=reading.site_id.encode())

    stats = Stats()
    await producer.start()
    await commands.start()
    log.info("started sites=%d interval=%ss", sites, interval.total_seconds())
    background = [
        asyncio.create_task(report(stats)),
        asyncio.create_task(listen_for_faults(commands, {s.site_id: s for s in substations})),
    ]
    start = datetime.now(UTC)
    try:
        async with asyncio.TaskGroup() as group:
            for n, substation in enumerate(substations):
                # Spread the substations evenly so they do not all send at the same moment.
                first_ts = start + interval * n / sites
                group.create_task(
                    run_substation(substation, first_ts, interval, send, stats, stop)
                )
    finally:
        for task in background:
            task.cancel()
        await commands.stop()
        await producer.stop()
        log.info("stopped acked=%d retries=%d", stats.acked, stats.retries)


if __name__ == "__main__":
    asyncio.run(main())
