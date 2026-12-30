from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from grid_telemetry.rules import Closed, Detector, Opened
from grid_telemetry.substation import FAULTS, Substation

START = datetime(2026, 1, 1, tzinfo=UTC)
NORMAL = Substation(7).read(START)


def at(second):
    return START + timedelta(seconds=second)


def feed(detector, second, site_id="PS-0007", arrived=None, **values):
    """Send one reading, then check for silent substations as the service does."""
    reading = replace(NORMAL, ts=at(second), site_id=site_id, **values)
    _, events = detector.handle(0, at(second if arrived is None else arrived), reading)
    return events + detector.check_silence(0)


def feed_all(detector, seconds, **values):
    return [event for s in seconds for event in feed(detector, s, **values)]


def test_overheat_opens_once_after_ten_seconds():
    events = feed_all(Detector(), range(60), transformer_temp_c=95.0)
    assert events == [Opened("PS-0007", "overheat", at(0), at(10), 95.0)]


def test_short_spike_is_ignored():
    detector = Detector()
    events = feed_all(detector, range(10), transformer_temp_c=95.0)
    events += feed_all(detector, range(10, 30))
    assert events == []


def test_value_near_the_limit_does_not_close_the_incident():
    detector = Detector()
    feed_all(detector, range(11), transformer_temp_c=95.0)
    assert feed(detector, 11, transformer_temp_c=89.9) == []
    assert feed(detector, 12, transformer_temp_c=90.1) == []
    assert feed(detector, 13, transformer_temp_c=84.9) == [Closed("PS-0007", "overheat", at(13))]


@pytest.mark.parametrize(
    ("kind", "values", "hold"),
    [
        ("voltage", {"voltage_kv": 9.4}, 5),
        ("voltage", {"voltage_kv": 11.1}, 5),
        ("overcurrent", {"current_a": 441.0}, 10),
        ("breaker_open", {"breaker_closed": False}, 0),
    ],
)
def test_other_rules_open_after_their_hold_time(kind, values, hold):
    [event] = feed_all(Detector(), range(30), **values)
    assert (event.kind, event.opened_at) == (kind, at(hold))


def test_silent_substation_is_reported_and_closed_when_it_returns():
    detector = Detector()
    feed(detector, 0, "PS-0007")
    events = feed_all(detector, range(20), site_id="PS-0008")
    assert events == [Opened("PS-0007", "silence", at(0), at(16), None)]
    assert feed(detector, 20, "PS-0007") == [Closed("PS-0007", "silence", at(20))]


def test_platform_outage_is_not_reported_as_silent_substations():
    detector = Detector()
    for site in ("PS-0007", "PS-0008"):
        feed(detector, 0, site)
    # Kafka was down for a minute. PS-0008 comes back first and sends its backlog.
    events = [e for s in range(1, 60) for e in feed(detector, s, "PS-0008", arrived=60)]
    events += feed(detector, 1, "PS-0007", arrived=61)
    assert events == []


def test_restart_continues_the_countdown():
    before = Detector()
    for second in range(7):
        reading = replace(NORMAL, ts=at(second), transformer_temp_c=95.0)
        state, _ = before.handle(0, at(second), reading)

    after = Detector()
    after.restore([deepcopy(state)])
    # The last three readings arrive again, because their offsets were not committed.
    events = feed_all(after, range(4, 20), transformer_temp_c=95.0)
    assert events == [Opened("PS-0007", "overheat", at(0), at(10), 95.0)]


@pytest.mark.parametrize("fault", FAULTS)
def test_simulated_fault_is_detected_and_then_closed(fault):
    detector = Detector()
    substation, neighbour = Substation(7), Substation(8)
    substation.inject(fault, until=at(30))
    events = []
    for second in range(-5, 60):
        # The fault begins at second 0.
        for site in (substation if second >= 0 else Substation(7), neighbour):
            if reading := site.read(at(second)):
                events += detector.handle(0, at(second), reading)[1]
        events += detector.check_silence(0)
    assert [(type(e), e.site_id, e.kind) for e in events] == [
        (Opened, "PS-0007", fault),
        (Closed, "PS-0007", fault),
    ]
