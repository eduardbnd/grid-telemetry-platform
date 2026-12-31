import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace

import asyncpg
import pytest

from grid_telemetry.substation import Substation
from grid_telemetry.writer import parse, store

READINGS = [Substation(n).read(datetime(2026, 1, 1, tzinfo=UTC)) for n in (1, 2)]


def run_store(insert_results, stopping=False):
    """Run store() with scripted insert results and return the order of calls."""
    calls = []
    results = iter(insert_results)

    async def insert(readings):
        calls.append("insert")
        result = next(results)
        if isinstance(result, Exception):
            raise result
        return result

    async def commit():
        calls.append("commit")

    async def scenario():
        stop = asyncio.Event()
        if stopping:
            stop.set()
        return await store(READINGS, insert, commit, stop, retry_delay=0)

    try:
        asyncio.run(scenario())
    except Exception as error:
        calls.append(type(error).__name__)
    return calls


def test_offset_is_committed_only_after_insert():
    assert run_store([2]) == ["insert", "commit"]


def test_insert_is_retried_while_database_is_down():
    down = ConnectionRefusedError()
    assert run_store([down, down, 2]) == ["insert", "insert", "insert", "commit"]


def test_insert_is_retried_when_connection_breaks_during_a_query():
    broken = asyncpg.InternalClientError("another operation is in progress")
    assert run_store([broken, 2]) == ["insert", "insert", "commit"]


def test_stopping_during_outage_does_not_commit():
    assert run_store([ConnectionRefusedError()], stopping=True) == ["insert"]


def test_unexpected_error_stops_the_service_without_commit():
    assert run_store([RuntimeError()]) == ["insert", "RuntimeError"]


@pytest.mark.parametrize("bad", [b"not json", b"{}", b"[]"])
def test_bad_message_is_skipped(bad):
    values = [READINGS[0].to_json(), bad, READINGS[1].to_json()]
    messages = [SimpleNamespace(value=v, partition=0, offset=i) for i, v in enumerate(values)]
    assert parse(messages) == READINGS
