"""A simple model of one 10 kV substation."""

import random
from datetime import datetime

from grid_telemetry.reading import Reading

AMBIENT_TEMP_C = 20.0
FULL_LOAD_HEATING_C = 50.0
RATED_CURRENT_A = 400.0


class Substation:
    def __init__(self, number: int) -> None:
        self.site_id = f"PS-{number:04d}"
        self._random = random.Random(number)
        self._load = self._random.uniform(0.4, 0.7)
        self._temp = self._target_temp()

    def _target_temp(self) -> float:
        return AMBIENT_TEMP_C + FULL_LOAD_HEATING_C * self._load**2

    def read(self, ts: datetime) -> Reading:
        # The load drifts, and the transformer warms up or cools down slowly after it.
        self._load = min(0.9, max(0.2, self._load + self._random.gauss(0, 0.005)))
        self._temp += (self._target_temp() - self._temp) * 0.01
        return Reading(
            site_id=self.site_id,
            ts=ts,
            voltage_kv=round(10.5 - 0.4 * self._load + self._random.gauss(0, 0.02), 3),
            current_a=round(RATED_CURRENT_A * self._load, 1),
            frequency_hz=round(50 + self._random.gauss(0, 0.01), 3),
            transformer_temp_c=round(self._temp, 2),
            breaker_closed=True,
        )
