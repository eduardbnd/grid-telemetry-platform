"""The message format shared by all services."""

import json
from dataclasses import asdict, dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class Reading:
    site_id: str
    ts: datetime
    voltage_kv: float
    current_a: float
    frequency_hz: float
    transformer_temp_c: float
    breaker_closed: bool

    def to_json(self) -> bytes:
        return json.dumps(asdict(self) | {"ts": self.ts.isoformat()}).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> "Reading":
        data = json.loads(raw)
        return cls(**data | {"ts": datetime.fromisoformat(data["ts"])})
