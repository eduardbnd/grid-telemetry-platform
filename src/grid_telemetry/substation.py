"""A simple model of one 10 kV substation."""

import random
from dataclasses import replace
from datetime import datetime

from grid_telemetry.reading import Reading

AMBIENT_TEMP_C = 20.0
FULL_LOAD_HEATING_C = 50.0
RATED_CURRENT_A = 400.0

FAULTS = ("overheat", "voltage", "overcurrent", "breaker_open", "silence")


class Substation:
    def __init__(self, number: int) -> None:
        self.site_id = f"PS-{number:04d}"
        self._random = random.Random(number)
        self._load = self._random.uniform(0.4, 0.7)
        self._temp = self._target_temp()
        self._fault_until: dict[str, datetime] = {}

    def inject(self, fault: str, until: datetime) -> None:
        self._fault_until[fault] = until

    def _target_temp(self) -> float:
        return AMBIENT_TEMP_C + FULL_LOAD_HEATING_C * self._load**2

    def read(self, ts: datetime) -> Reading | None:
        """Return None while the substation is silent."""
        # The load drifts, and the transformer warms up or cools down slowly after it.
        self._load = min(0.9, max(0.2, self._load + self._random.gauss(0, 0.005)))
        self._temp += (self._target_temp() - self._temp) * 0.01
        reading = Reading(
            site_id=self.site_id,
            ts=ts,
            voltage_kv=round(10.5 - 0.4 * self._load + self._random.gauss(0, 0.02), 3),
            current_a=round(RATED_CURRENT_A * self._load, 1),
            frequency_hz=round(50 + self._random.gauss(0, 0.01), 3),
            transformer_temp_c=round(self._temp, 2),
            breaker_closed=True,
        )
        for fault, until in self._fault_until.items():
            if ts < until and reading is not None:
                reading = self._apply(fault, reading)
        return reading

    def _apply(self, fault: str, reading: Reading) -> Reading | None:
        match fault:
            case "overheat":
                temp = round(96 + self._random.gauss(0, 0.5), 2)
                return replace(reading, transformer_temp_c=temp)
            case "voltage":
                return replace(reading, voltage_kv=round(8.9 + self._random.gauss(0, 0.02), 3))
            case "overcurrent":
                return replace(reading, current_a=round(480 + self._random.gauss(0, 2), 1))
            case "breaker_open":
                return replace(reading, breaker_closed=False, current_a=0.0)
            case "silence":
                return None
            case _:
                raise ValueError(f"unknown fault: {fault}")
