"""S8 데이터 품질 체크 단위 테스트.

일부러 결측 구간·이상치·지연 도착 데이터를 합성해 batch.quality의 판정 함수들이
정확히 그 행만 잡아내는지 검증한다(절대 규칙 2 — 위반 레코드는 격리·카운트되어야 한다).
실제 TimescaleDB/MinIO 없이도 도는 순수 함수 테스트라 항상 실행된다(skip 없음).
"""

from datetime import datetime, timedelta, timezone

import polars as pl

from batch.quality import detect_late_arrivals, detect_missing_gaps, flag_outliers


def _ts(seconds: int) -> datetime:
    return datetime(2026, 6, 30, 0, 0, 0, tzinfo=timezone.utc) + timedelta(seconds=seconds)


def test_flag_outliers_marks_only_the_injected_extreme_value():
    # power-meter-01 voltage: 정상 노이즈(220±2V) 9개 + 의도적 극단값 1개(900V)
    normal_values = [220.0, 221.0, 219.0, 220.5, 218.5, 221.5, 219.5, 220.0, 222.0]
    df = pl.DataFrame(
        {
            "asset_id": ["power-meter-01"] * (len(normal_values) + 1),
            "metric": ["voltage"] * (len(normal_values) + 1),
            "value": normal_values + [900.0],
        }
    )

    result = flag_outliers(df)

    outliers = result.filter(pl.col("is_outlier"))
    assert outliers.height == 1, "주입한 이상치 1개만 잡아야 한다"
    assert outliers["value"].to_list() == [900.0]
    assert result.filter(~pl.col("is_outlier")).height == len(normal_values)


def test_detect_missing_gaps_flags_only_the_injected_gap():
    # motor-01 rpm: 1초 간격 정상 6개 → 의도적으로 5초(>3초 임계값) 비운 뒤 재개
    asset_id = "motor-01"
    metric = "rpm"
    timestamps = [_ts(i) for i in range(6)] + [_ts(11)]  # 6초 지점이 아니라 11초 지점에서 재개
    df = pl.DataFrame(
        {
            "asset_id": [asset_id] * len(timestamps),
            "metric": [metric] * len(timestamps),
            "event_time": timestamps,
        }
    )

    gaps = detect_missing_gaps(df, threshold_s=3.0)

    # Windows + polars의 .row(named=True)는 tzdata 미설치 환경에서 zoneinfo("UTC") 조회가
    # 실패해 PanicException을 던진다(이 저장소의 환경 특이 버그) — 컬럼 단위 접근으로 우회.
    assert gaps.height == 1, "주입한 결측 구간 1개만 잡아야 한다"
    assert gaps["asset_id"].to_list() == [asset_id]
    assert gaps["metric"].to_list() == [metric]
    assert gaps["gap_seconds"].to_list() == [6.0]  # 5초 -> 11초


def test_detect_missing_gaps_clean_stream_has_no_gaps():
    timestamps = [_ts(i) for i in range(10)]  # 1초 간격, 결측 없음
    df = pl.DataFrame(
        {
            "asset_id": ["conveyor-01"] * len(timestamps),
            "metric": ["speed"] * len(timestamps),
            "event_time": timestamps,
        }
    )

    gaps = detect_missing_gaps(df, threshold_s=3.0)
    assert gaps.height == 0


def test_detect_late_arrivals_flags_only_the_injected_delay():
    event_times = [_ts(i) for i in range(5)]
    # 정상: ingest_time이 event_time + 1초. 마지막 행만 +40초(>30초 임계값)로 의도적 지연.
    ingest_times = [event_times[i] + timedelta(seconds=1) for i in range(4)] + [
        event_times[4] + timedelta(seconds=40)
    ]
    df = pl.DataFrame(
        {
            "asset_id": ["motor-02"] * 5,
            "metric": ["temperature"] * 5,
            "event_time": event_times,
            "ingest_time": ingest_times,
        }
    )

    late = detect_late_arrivals(df, threshold_s=30.0)

    assert late.height == 1, "주입한 지연 도착 1건만 잡아야 한다"
    assert late["ingest_lag_s"].to_list() == [40.0]
