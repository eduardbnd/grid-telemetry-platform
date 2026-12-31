"""Database access shared by the services."""

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable

import asyncpg
from prometheus_client import Counter, Histogram

from grid_telemetry.service import heartbeat

log = logging.getLogger("database")

DATABASE_RETRIES = Counter("grid_database_retries_total", "Attempts that found the database down")
SAVE_SECONDS = Histogram(
    "grid_save_seconds",
    "Time to save one batch",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)

# Errors that go away when the database comes back. Anything else is a bug and
# must stop the service instead of being retried forever.
DATABASE_UNAVAILABLE = (
    OSError,
    asyncpg.InterfaceError,
    asyncpg.PostgresConnectionError,
    asyncpg.OperatorInterventionError,
    asyncpg.InsufficientResourcesError,
    # The driver raises this when the server closes the connection in the middle of a query.
    asyncpg.InternalClientError,
)


class Stopping(Exception):
    """The service was asked to stop while the database was unavailable."""


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        os.getenv("DATABASE_URL", "postgresql://grid:grid@localhost:5432/grid"),
        min_size=0,
        max_size=1,
        timeout=5,
        command_timeout=30,
    )


async def retry_until_available[T](
    operation: Callable[[], Awaitable[T]], stop: asyncio.Event, retry_delay: float = 1.0
) -> T:
    while True:
        try:
            return await operation()
        except DATABASE_UNAVAILABLE as error:
            if stop.is_set():
                raise Stopping from error
            log.warning("unavailable, retrying: %r", error)
            DATABASE_RETRIES.inc()
            heartbeat()  # Waiting for the database is normal, a restart would not help.
            await asyncio.sleep(retry_delay)
