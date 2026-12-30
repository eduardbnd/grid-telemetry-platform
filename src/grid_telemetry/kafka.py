"""Kafka helpers shared by the consumers."""

import logging

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError, IllegalStateError

from grid_telemetry.reading import Reading

log = logging.getLogger("kafka")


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
