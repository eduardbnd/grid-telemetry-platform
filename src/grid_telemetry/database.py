"""Database access shared by the services."""

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable

import asyncpg

from grid_telemetry.service import heartbeat

log = logging.getLogger("database")

# Errors that go away when the database comes back. Anything else is a bug and
# must stop the service instead of being retried forever.
DATABASE_UNAVAILABLE = (
    OSError,
    asyncpg.InterfaceError,
    asyncpg.PostgresConnectionError,
    asyncpg.OperatorInterventionError,
    asyncpg.InsufficientResourcesError,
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
            heartbeat()  # Waiting for the database is normal, a restart would not help.
            await asyncio.sleep(retry_delay)
