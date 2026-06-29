from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from contracts import AssetType, Reading, Unit


def _base_kwargs() -> dict:
    return dict(
        asset_id="power-meter-01",
        asset_type=AssetType.POWER_METER,
        metric="voltage",
        value=221.5,
        unit=Unit.VOLT,
        event_time=datetime.now(timezone.utc),
    )


def test_valid_reading_is_accepted() -> None:
    reading = Reading(**_base_kwargs())
    assert reading.quality == "ok"
    assert reading.ingest_time is None


def test_rejects_naive_datetime() -> None:
    kwargs = _base_kwargs()
    kwargs["event_time"] = datetime.now()  # tz 없음
    with pytest.raises(ValidationError):
        Reading(**kwargs)


def test_rejects_non_utc_timezone() -> None:
    kwargs = _base_kwargs()
    kst = timezone(timedelta(hours=9))
    kwargs["event_time"] = datetime.now(kst)
    with pytest.raises(ValidationError):
        Reading(**kwargs)


def test_rejects_unknown_metric() -> None:
    kwargs = _base_kwargs()
    kwargs["metric"] = "pressure"  # 데이터 계약에 없는 metric
    with pytest.raises(ValidationError):
        Reading(**kwargs)


def test_rejects_unit_mismatch() -> None:
    kwargs = _base_kwargs()
    kwargs["unit"] = Unit.AMPERE  # voltage는 VOLT여야 함
    with pytest.raises(ValidationError):
        Reading(**kwargs)


def test_rejects_value_outside_contract_range() -> None:
    kwargs = _base_kwargs()
    kwargs["value"] = 9999.0
    with pytest.raises(ValidationError):
        Reading(**kwargs)
