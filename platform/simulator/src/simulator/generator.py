import math
import random
from datetime import datetime, timezone
from typing import Literal

from contracts import AssetType, METRIC_REGISTRY, Reading

# 설비 정상 운전 범위 (계약상 허용 범위 METRIC_REGISTRY.value_range보다 좁다).
# 이상치는 이 범위를 벗어나 계약 상한 근처까지 튀는 값으로 모사한다.
NOMINAL_RANGES: dict[str, tuple[float, float]] = {
    "voltage": (215.0, 225.0),
    "current": (10.0, 20.0),
    "power": (2.0, 4.0),
    "rpm": (1400.0, 1600.0),
    "temperature": (40.0, 70.0),
    "vibration": (1.0, 4.0),
    "speed": (0.8, 1.5),
    "load": (50.0, 80.0),
}

DRIFT_PERIOD_SECONDS = 300.0  # 5분 주기로 완만하게 흔들리는 정상 운전 변동


class ReadingGenerator:
    """설비별·Metric별 현실적인 시계열을 생성한다.

    구성 요소:
    - 완만한 드리프트(sine, 5분 주기): 부하 변동 같은 자연스러운 운전 패턴.
    - 가우시안 노이즈: 센서 측정 잡음.
    - 결측(missing_rate): 이번 틱은 아예 값을 내보내지 않는다(통신 끊김 모사).
    - 이상치(outlier_rate): 정상 범위를 벗어나 계약 상한 근처까지 튀는 값
      (과부하·이상 진동 같은 장애 전조를 모사). quality="outlier"로 표시되며,
      여전히 계약(METRIC_REGISTRY.value_range) 안에 있어 스키마 검증은 통과한다 —
      통계적 이상은 스키마가 아니라 다운스트림 데이터 품질 체크(S8)가 잡아야 한다는
      설계를 그대로 반영한다.
    """

    def __init__(
        self,
        *,
        outlier_rate: float = 0.005,
        missing_rate: float = 0.01,
        rng: random.Random | None = None,
    ) -> None:
        self.outlier_rate = outlier_rate
        self.missing_rate = missing_rate
        self._rng = rng or random.Random()
        self._phase_offset: dict[tuple[str, str], float] = {}

    def _phase(self, asset_id: str, metric: str) -> float:
        key = (asset_id, metric)
        if key not in self._phase_offset:
            self._phase_offset[key] = self._rng.uniform(0, 2 * math.pi)
        return self._phase_offset[key]

    def next_reading(
        self,
        asset_id: str,
        asset_type: AssetType,
        metric: str,
        *,
        now: datetime | None = None,
    ) -> Reading | None:
        if self._rng.random() < self.missing_rate:
            return None

        spec = METRIC_REGISTRY[metric]
        lo, hi = NOMINAL_RANGES[metric]
        mid = (lo + hi) / 2
        amplitude = (hi - lo) / 2

        moment = now or datetime.now(timezone.utc)
        t = moment.timestamp()
        phase = self._phase(asset_id, metric)
        drift = amplitude * 0.5 * math.sin(2 * math.pi * t / DRIFT_PERIOD_SECONDS + phase)
        noise = self._rng.gauss(0, amplitude * 0.05)
        value = mid + drift + noise
        quality: Literal["ok", "outlier"] = "ok"

        contract_lo, contract_hi = spec.value_range
        if self._rng.random() < self.outlier_rate:
            quality = "outlier"
            value = contract_hi - (contract_hi - hi) * self._rng.uniform(0.0, 0.3)

        value = max(contract_lo, min(contract_hi, value))

        return Reading(
            asset_id=asset_id,
            asset_type=asset_type,
            metric=metric,
            value=round(value, 4),
            unit=spec.unit,
            event_time=moment,
            quality=quality,
        )
