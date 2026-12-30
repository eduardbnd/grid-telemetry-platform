"""Fault detection rules. No Kafka and no database here, only logic."""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from grid_telemetry.reading import Reading

SILENCE = "silence"
SILENCE_AFTER = timedelta(seconds=15)
# If a whole partition was quiet for this long, the platform was down, not the substations.
PARTITION_PAUSE = timedelta(seconds=5)


@dataclass(frozen=True)
class Rule:
    kind: str
    hold: timedelta
    value: Callable[[Reading], float | None]
    is_bad: Callable[[Reading], bool]
    # Stricter than "not bad", so a value near the limit does not reopen the incident.
    is_recovered: Callable[[Reading], bool]


RULES = (
    Rule(
        "overheat", timedelta(seconds=10), lambda r: r.transformer_temp_c,
        is_bad=lambda r: r.transformer_temp_c > 90,
        is_recovered=lambda r: r.transformer_temp_c < 85,
    ),
    Rule(
        "voltage", timedelta(seconds=5), lambda r: r.voltage_kv,
        is_bad=lambda r: r.voltage_kv < 9.5 or r.voltage_kv > 11,
        is_recovered=lambda r: 9.6 < r.voltage_kv < 10.9,
    ),
    Rule(
        "overcurrent", timedelta(seconds=10), lambda r: r.current_a,
        is_bad=lambda r: r.current_a > 440,
        is_recovered=lambda r: r.current_a < 420,
    ),
    Rule(
        "breaker_open", timedelta(0), lambda r: None,
        is_bad=lambda r: not r.breaker_closed,
        is_recovered=lambda r: r.breaker_closed,
    ),
)


@dataclass(frozen=True)
class Opened:
    site_id: str
    kind: str
    started_at: datetime
    opened_at: datetime
    value: float | None


@dataclass(frozen=True)
class Closed:
    site_id: str
    kind: str
    closed_at: datetime


type Event = Opened | Closed


@dataclass
class SiteState:
    site_id: str
    partition: int
    last_ts: datetime
    last_arrival: datetime
    pending: dict[str, datetime] = field(default_factory=dict)
    open: set[str] = field(default_factory=set)


@dataclass
class PartitionActivity:
    active_since: datetime
    last_arrival: datetime


class Detector:
    """Holds the state of every substation in the partitions owned by this pod.

    `arrived_at` is the time the broker stored the message. It is the same when a
    message is read again, so a late Detector reaches the same conclusions.
    """

    def __init__(self) -> None:
        self._sites: dict[int, dict[str, SiteState]] = {}
        self._activity: dict[int, PartitionActivity] = {}

    def restore(self, states: list[SiteState]) -> None:
        self._sites = {}
        self._activity = {}
        for state in states:
            self._sites.setdefault(state.partition, {})[state.site_id] = state

    def handle(
        self, partition: int, arrived_at: datetime, reading: Reading
    ) -> tuple[SiteState, list[Event]]:
        self._note_activity(partition, arrived_at)
        sites = self._sites.setdefault(partition, {})
        site = sites.get(reading.site_id)
        if site is None:
            site = SiteState(reading.site_id, partition, reading.ts, arrived_at)
            sites[reading.site_id] = site
        elif reading.ts <= site.last_ts:
            return site, []  # Already processed before a restart.

        events = self._open_if_silent(site, arrived_at)
        if SILENCE in site.open:
            site.open.remove(SILENCE)
            events.append(Closed(site.site_id, SILENCE, reading.ts))
        if reading.ts - site.last_ts > SILENCE_AFTER:
            site.pending.clear()  # "Bad for 10 seconds" needs readings, not a gap.

        for rule in RULES:
            events += self._apply(rule, site, reading)
        site.last_ts = reading.ts
        site.last_arrival = arrived_at
        return site, events

    def check_silence(self, partition: int) -> list[Event]:
        """Compare every substation with the newest message in its partition."""
        activity = self._activity.get(partition)
        if activity is None:
            return []
        return [
            event
            for site in self._sites[partition].values()
            for event in self._open_if_silent(site, activity.last_arrival)
        ]

    def _apply(self, rule: Rule, site: SiteState, reading: Reading) -> list[Event]:
        if rule.kind in site.open:
            if rule.is_recovered(reading):
                site.open.remove(rule.kind)
                return [Closed(site.site_id, rule.kind, reading.ts)]
            return []
        if not rule.is_bad(reading):
            site.pending.pop(rule.kind, None)
            return []
        started_at = site.pending.setdefault(rule.kind, reading.ts)
        if reading.ts - started_at < rule.hold:
            return []
        del site.pending[rule.kind]
        site.open.add(rule.kind)
        return [Opened(site.site_id, rule.kind, started_at, reading.ts, rule.value(reading))]

    def _note_activity(self, partition: int, arrived_at: datetime) -> None:
        activity = self._activity.get(partition)
        if activity is None:
            self._activity[partition] = PartitionActivity(arrived_at, arrived_at)
            return
        if arrived_at - activity.last_arrival > PARTITION_PAUSE:
            activity.active_since = arrived_at
        activity.last_arrival = max(activity.last_arrival, arrived_at)

    def _open_if_silent(self, site: SiteState, now: datetime) -> list[Event]:
        quiet_since = max(site.last_arrival, self._activity[site.partition].active_since)
        if SILENCE in site.open or now - quiet_since <= SILENCE_AFTER:
            return []
        site.open.add(SILENCE)
        return [Opened(site.site_id, SILENCE, site.last_ts, now, None)]
