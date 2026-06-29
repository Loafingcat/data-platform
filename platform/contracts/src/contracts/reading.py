from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, field_validator, model_validator

from contracts.assets import AssetType
from contracts.metrics import METRIC_REGISTRY
from contracts.units import Unit


class Reading(BaseModel):
    """계측 레코드 1점 — 절대 규칙 2/3을 코드로 강제하는 데이터 계약.

    - metric/unit은 METRIC_REGISTRY에 등록된 조합이어야 한다 (규칙 2).
    - event_time은 반드시 UTC tz-aware datetime이어야 한다 (규칙 3).
    - ingest_time은 수집기가 채운다(S2). 시뮬레이터 단계에서는 비워둔다.
    """

    asset_id: str
    asset_type: AssetType
    metric: str
    value: float
    unit: Unit
    event_time: datetime
    ingest_time: datetime | None = None
    quality: Literal["ok", "outlier"] = "ok"

    @field_validator("event_time", "ingest_time")
    @classmethod
    def _must_be_utc(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return v
        if v.tzinfo is None or v.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("timestamp must be tz-aware UTC")
        return v

    @model_validator(mode="after")
    def _metric_must_be_known_and_value_in_contract(self) -> "Reading":
        spec = METRIC_REGISTRY.get(self.metric)
        if spec is None:
            raise ValueError(f"unknown metric '{self.metric}' — not in data contract")
        if self.unit != spec.unit:
            raise ValueError(
                f"metric '{self.metric}' must have unit {spec.unit}, got {self.unit}"
            )
        lo, hi = spec.value_range
        if not (lo <= self.value <= hi):
            raise ValueError(
                f"metric '{self.metric}' value {self.value} outside contract range "
                f"({lo}, {hi})"
            )
        return self
