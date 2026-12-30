"""Sends new and finished incidents to Telegram."""

import asyncio
import logging
import os
import sys
from collections import defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime

import asyncpg
from prometheus_client import Counter

from grid_telemetry.database import Stopping, create_pool, retry_until_available
from grid_telemetry.service import (
    configure_logging,
    heartbeat,
    start_metrics_server,
    stop_on_signal,
)
from grid_telemetry.telegram import TelegramError, send_message

log = logging.getLogger("notifier")

MESSAGES = Counter("grid_telegram_messages_total", "Messages accepted by Telegram")
TELEGRAM_ERRORS = Counter("grid_telegram_errors_total", "Failed attempts to send a message")

POLL_SECONDS = 1
MAX_DETAILED_LINES = 10

LABELS = {
    "overheat": ("transformer overheating", "°C"),
    "voltage": ("voltage out of range", "kV"),
    "overcurrent": ("overcurrent", "A"),
    "breaker_open": ("circuit breaker open", ""),
    "silence": ("connection lost", ""),
}

FETCH_PENDING = """
SELECT id, site_id, kind, value, started_at, closed_at,
       opened_notified_at IS NOT NULL AS opening_sent
FROM incidents
WHERE opened_notified_at IS NULL OR (closed_at IS NOT NULL AND closed_notified_at IS NULL)
ORDER BY id
LIMIT 5000
"""

MARK_SENT = """
UPDATE incidents
SET opened_notified_at = coalesce(opened_notified_at, now()),
    closed_notified_at = CASE WHEN id = ANY($2::bigint[]) THEN now() END
WHERE id = ANY($1::bigint[])
"""


@dataclass(frozen=True)
class Incident:
    id: int
    site_id: str
    kind: str
    value: float | None
    started_at: datetime
    closed_at: datetime | None
    opening_sent: bool

    @property
    def icon(self) -> str:
        if self.closed_at is None:
            return "🔴"
        return "🟢" if self.opening_sent else "🟡"


def describe(incident: Incident) -> str:
    label, unit = LABELS[incident.kind]
    if incident.value is not None:
        label += f" ({incident.value:.1f} {unit})"
    if incident.closed_at is None:
        ending = f", since {incident.started_at:%H:%M:%S} UTC"
    else:
        seconds = (incident.closed_at - incident.started_at).total_seconds()
        ending = f" is over, lasted {seconds:.0f} s"
    return f"{incident.icon} {incident.site_id}: {label}{ending}"


def build_message(incidents: list[Incident]) -> str:
    if len(incidents) <= MAX_DETAILED_LINES:
        return "\n".join(describe(i) for i in incidents)

    groups: dict[tuple[str, str], list[str]] = defaultdict(list)
    for i in incidents:
        groups[i.icon, i.kind].append(i.site_id)
    titles = {"🔴": "started", "🟢": "over", "🟡": "started and already over"}
    lines = []
    for (icon, kind), sites in sorted(groups.items()):
        examples = ", ".join(sites[:3]) + (f" and {len(sites) - 3} more" if len(sites) > 3 else "")
        lines.append(f"{icon} {LABELS[kind][0]}, {titles[icon]}: {len(sites)} ({examples})")
    return "\n".join(lines)


async def notify_once(
    fetch: Callable[[], Awaitable[list[Incident]]],
    send: Callable[[str], Awaitable[None]],
    mark_sent: Callable[[list[Incident]], Awaitable[None]],
) -> int:
    """Send first, mark second: a crash in between causes a repeat, not a missed alarm."""
    incidents = await fetch()
    if incidents:
        await send(build_message(incidents))
        await mark_sent(incidents)
    return len(incidents)


async def main() -> None:
    configure_logging()
    start_metrics_server()
    token, chat_id = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        sys.exit("Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in the .env file")

    stop = stop_on_signal()
    pool: asyncpg.Pool = await create_pool()

    async def fetch() -> list[Incident]:
        rows = await retry_until_available(lambda: pool.fetch(FETCH_PENDING), stop)
        return [Incident(**row) for row in rows]

    async def send(text: str) -> None:
        await asyncio.to_thread(send_message, token, chat_id, text)

    async def mark_sent(incidents: list[Incident]) -> None:
        ids = [i.id for i in incidents]
        closed_ids = [i.id for i in incidents if i.closed_at is not None]
        await retry_until_available(lambda: pool.execute(MARK_SENT, ids, closed_ids), stop)

    log.info("started")
    try:
        while not stop.is_set():
            heartbeat()
            delay = POLL_SECONDS
            try:
                if count := await notify_once(fetch, send, mark_sent):
                    log.info("sent incidents=%d", count)
                    MESSAGES.inc()
            except TelegramError as error:
                # The incidents stay in the database and will be sent on a later attempt.
                delay = error.retry_after
                TELEGRAM_ERRORS.inc()
                log.warning("telegram failed, retrying in %ss: %s", delay, error)
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except TimeoutError:
                pass
    except Stopping:
        pass
    finally:
        await pool.close()
        log.info("stopped")


if __name__ == "__main__":
    asyncio.run(main())
