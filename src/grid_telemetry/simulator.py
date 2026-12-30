"""Simulates many substations and sends their readings to Kafka."""

import asyncio
import logging
import os
import signal
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from grid_telemetry.reading import Reading
from grid_telemetry.substation import Substation

log = logging.getLogger("simulator")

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
            return
        except KafkaError:
            if stop.is_set():
                return
            stats.retries += 1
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
        await send_until_acked(send, substation.read(ts), stats, stop)
        ts += interval


async def report(stats: Stats, period: float = 5.0) -> None:
    previous = 0
    while True:
        await asyncio.sleep(period)
        rate = (stats.acked - previous) / period
        previous = stats.acked
        log.info("acked=%d rate=%.0f/s retries=%d", stats.acked, rate, stats.retries)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.CRITICAL)

    sites = int(os.getenv("SITES", "1000"))
    interval = timedelta(seconds=float(os.getenv("INTERVAL_SECONDS", "1")))
    topic = os.getenv("KAFKA_TOPIC", "telemetry")

    producer = AIOKafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"),
        acks="all",
        linger_ms=20,
        request_timeout_ms=10_000,
    )

    async def send(reading: Reading) -> None:
        await producer.send_and_wait(topic, reading.to_json(), key=reading.site_id.encode())

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    stats = Stats()
    await producer.start()
    log.info("started sites=%d interval=%ss", sites, interval.total_seconds())
    reporter = asyncio.create_task(report(stats))
    start = datetime.now(UTC)
    try:
        async with asyncio.TaskGroup() as group:
            for n in range(sites):
                # Spread the substations evenly so they do not all send at the same moment.
                first_ts = start + interval * n / sites
                group.create_task(
                    run_substation(Substation(n + 1), first_ts, interval, send, stats, stop)
                )
    finally:
        reporter.cancel()
        await producer.stop()
        log.info("stopped acked=%d retries=%d", stats.acked, stats.retries)


if __name__ == "__main__":
    asyncio.run(main())
