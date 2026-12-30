"""Kafka helpers shared by the consumers."""

import logging
import os

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError, IllegalStateError

from grid_telemetry.reading import Reading

log = logging.getLogger("kafka")


def create_consumer(group: str) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"),
        group_id=group,
        # Each service commits by itself, after its work is saved.
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        # Let the broker collect up to 200 ms of data, so batches are not tiny.
        fetch_min_bytes=64 * 1024,
        fetch_max_wait_ms=200,
        # Give up quickly on a broker whose node has disappeared.
        request_timeout_ms=10_000,
    )


def parse_message(message) -> Reading | None:
    """Return None for a broken message, so that it cannot block the partition."""
    try:
        return Reading.from_json(message.value)
    except (ValueError, TypeError, KeyError) as error:
        log.error(
            "skipped bad message partition=%d offset=%d: %r",
            message.partition, message.offset, error,
        )
        return None


async def commit_batch(consumer: AIOKafkaConsumer, batch: dict) -> None:
    try:
        await consumer.commit({tp: messages[-1].offset + 1 for tp, messages in batch.items()})
    except (CommitFailedError, IllegalStateError):
        # Another pod took over these partitions. It will read the batch again,
        # and both services ignore readings they have already stored.
        log.warning("partitions were reassigned before the commit")


async def total_lag(consumer: AIOKafkaConsumer) -> int:
    lag = 0
    for tp in consumer.assignment():
        lag += max(0, (consumer.highwater(tp) or 0) - await consumer.position(tp))
    return lag
