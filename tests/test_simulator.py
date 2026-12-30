import asyncio
from datetime import UTC, datetime, timedelta

from aiokafka.errors import KafkaConnectionError

from grid_telemetry.reading import Reading
from grid_telemetry.simulator import Stats, run_substation, send_until_acked
from grid_telemetry.substation import Substation

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def test_reading_survives_json_round_trip():
    reading = Substation(7).read(NOW)
    assert Reading.from_json(reading.to_json()) == reading


def test_normal_readings_stay_in_safe_range():
    substation = Substation(7)
    for second in range(10_000):
        r = substation.read(NOW + timedelta(seconds=second))
        assert 9.5 < r.voltage_kv < 11.0
        assert 0 < r.current_a < 400
        assert 49.8 < r.frequency_hz < 50.2
        assert 15 < r.transformer_temp_c < 70


def test_send_retries_the_same_reading_until_acked():
    attempts = []

    async def flaky_send(reading):
        attempts.append(reading)
        if len(attempts) < 3:
            raise KafkaConnectionError()

    stats = Stats()
    reading = Substation(1).read(NOW)
    asyncio.run(send_until_acked(flaky_send, reading, stats, asyncio.Event(), retry_delay=0))
    assert attempts == [reading] * 3
    assert (stats.acked, stats.retries) == (1, 2)


def test_missed_readings_are_sent_with_original_timestamps():
    sent = []
    interval = timedelta(seconds=1)
    start = datetime.now(UTC) - 10 * interval

    async def scenario():
        stop = asyncio.Event()

        async def send(reading):
            sent.append(reading.ts)
            if len(sent) == 10:
                stop.set()

        await run_substation(Substation(1), start, interval, send, Stats(), stop)

    asyncio.run(asyncio.wait_for(scenario(), timeout=1))
    assert sent == [start + interval * n for n in range(10)]
