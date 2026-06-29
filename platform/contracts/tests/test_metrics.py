import random

import pytest

from contracts.metrics import METRIC_REGISTRY, MetricSpec
from contracts.units import Unit


@pytest.mark.parametrize("metric_name", list(METRIC_REGISTRY))
def test_encode_decode_round_trip_within_resolution(metric_name: str) -> None:
    """절대 규칙 7: 인코딩 왕복 오차는 레지스터 분해능(1/scale)의 절반을 넘지 않아야 한다."""
    spec = METRIC_REGISTRY[metric_name]
    rng = random.Random(42)
    lo, hi = spec.value_range
    for _ in range(200):
        value = rng.uniform(lo, hi)
        raw = spec.encode(value)
        decoded = spec.decode(raw)
        assert abs(decoded - value) <= spec.resolution / 2 + 1e-9


def test_encode_rejects_out_of_range_value() -> None:
    spec = METRIC_REGISTRY["voltage"]
    with pytest.raises(ValueError):
        spec.encode(spec.value_range[1] + 1)


def test_encode_rejects_register_overflow() -> None:
    # 계약 범위 자체가 16비트 레지스터를 넘는 가상의 MetricSpec으로 overflow 가드를 검증한다
    # (실제 METRIC_REGISTRY 항목은 절대 16비트를 넘지 않도록 설계되어 있다).
    huge_value = 65_536 / 100 + 1
    spec = MetricSpec("huge", Unit.PERCENT, scale=100, value_range=(0.0, huge_value))
    with pytest.raises(ValueError):
        spec.encode(huge_value)
