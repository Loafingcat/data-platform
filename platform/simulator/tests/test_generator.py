import random
from datetime import datetime, timedelta, timezone

from contracts import AssetType, METRIC_REGISTRY, Reading
from simulator.generator import ReadingGenerator

N = 20_000
OUTLIER_RATE = 0.005
MISSING_RATE = 0.01


def _run(rng_seed: int = 7) -> list[Reading | None]:
    gen = ReadingGenerator(
        outlier_rate=OUTLIER_RATE, missing_rate=MISSING_RATE, rng=random.Random(rng_seed)
    )
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [
        gen.next_reading(
            "motor-01", AssetType.MOTOR, "temperature", now=start + timedelta(seconds=i)
        )
        for i in range(N)
    ]

# 큰 표본에서 1회 생성해 여러 테스트가 재사용 (각 테스트가 별도로 20k를 돌리면 느려진다)
_SAMPLES = _run()


def test_every_emitted_reading_satisfies_contract() -> None:
    emitted = [r for r in _SAMPLES if r is not None]
    assert len(emitted) > 0
    for reading in emitted:
        # Reading() 생성 자체가 pydantic 계약 검증이므로, 이미 만들어졌다는 사실 +
        # 필드 일관성만 다시 확인한다.
        spec = METRIC_REGISTRY[reading.metric]
        lo, hi = spec.value_range
        assert lo <= reading.value <= hi
        assert reading.unit == spec.unit
        assert reading.event_time.tzinfo is not None
        assert reading.event_time.utcoffset() == timezone.utc.utcoffset(None)


def test_missing_rate_within_statistical_tolerance() -> None:
    missing = sum(1 for r in _SAMPLES if r is None)
    observed_rate = missing / N
    assert abs(observed_rate - MISSING_RATE) < 0.005  # ±0.5%p 허용


def test_outlier_rate_within_statistical_tolerance() -> None:
    emitted = [r for r in _SAMPLES if r is not None]
    outliers = sum(1 for r in emitted if r.quality == "outlier")
    observed_rate = outliers / len(emitted)
    assert abs(observed_rate - OUTLIER_RATE) < 0.003  # ±0.3%p 허용


def test_outliers_deviate_from_nominal_band() -> None:
    from simulator.generator import NOMINAL_RANGES

    nominal_lo, nominal_hi = NOMINAL_RANGES["temperature"]
    outliers = [r for r in _SAMPLES if r is not None and r.quality == "outlier"]
    assert outliers
    assert all(r.value > nominal_hi for r in outliers)
