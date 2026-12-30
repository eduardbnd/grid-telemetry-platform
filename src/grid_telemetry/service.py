"""Startup code shared by all services."""

import asyncio
import logging
import signal
from pathlib import Path

HEARTBEAT_FILE = Path("/tmp/alive")


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)


def heartbeat() -> None:
    """Tell the Kubernetes liveness probe that the service is not stuck."""
    HEARTBEAT_FILE.touch()


def stop_on_signal() -> asyncio.Event:
    """Return an event that is set when the container is asked to stop."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    return stop
