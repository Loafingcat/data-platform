"""데이터 품질 판정 로직 (S5 Silver, S8 운영 품질 체크 공용).

S5 Silver 배치(`silver.py`)는 Lakehouse용 IQR 이상치 플래그를 이미 계산하고 있었다.
S8은 같은 통계 방식을 "최근 TimescaleDB 데이터에 대한 운영 알림"이라는 다른 목적으로
다시 쓴다 — 같은 판정 기준을 두 곳에서 따로 구현하면 "이상치"의 정의가 파이프라인
구간마다 달라지는 위험이 생기므로, 판정 함수 자체를 여기 하나로 모은다.

이 모듈은 detect만 한다 — 어떤 함수도 입력 DataFrame의 value를 고치거나 행을 지우지
않는다. 자동 정정을 하지 않는 이유는 ADR-0011 참고: 센서 원본(Reading)은 불변이어야
하고, 무엇이 "이상하다"는 판단은 결국 운영자가 설비 상태를 보고 내려야 한다.
"""

import polars as pl

DEFAULT_MISSING_GAP_THRESHOLD_S = 3.0  # 샘플링 주기(1초)의 3배 — ADR-0011
DEFAULT_LATE_ARRIVAL_THRESHOLD_S = 30.0  # ADR-0011


def iqr_fences(s: pl.Series) -> tuple[float, float]:
    """IQR 1.5x 규칙으로 (하한, 상한) 펜스를 계산한다."""
    q1 = s.quantile(0.25)
    q3 = s.quantile(0.75)
    iqr = q3 - q1
    return q1 - 1.5 * iqr, q3 + 1.5 * iqr


def flag_outliers(
    df: pl.DataFrame,
    group_cols: list[str] = ["asset_id", "metric"],
    value_col: str = "value",
) -> pl.DataFrame:
    """그룹(기본: asset_id, metric)별 IQR 펜스를 벗어나는 행에 is_outlier=True를 붙인다.

    그룹별로 계산하는 이유: 설비/메트릭마다 정상값의 분포(전압 vs RPM)가 전혀 달라서,
    전체를 한 분포로 보면 정상값도 이상치로 잘못 판정된다.
    """
    stats = (
        df.group_by(group_cols)
        .agg(
            pl.col(value_col).quantile(0.25).alias("_q1"),
            pl.col(value_col).quantile(0.75).alias("_q3"),
        )
        .with_columns((pl.col("_q3") - pl.col("_q1")).alias("_iqr"))
        .with_columns(
            (pl.col("_q1") - 1.5 * pl.col("_iqr")).alias("_fence_lo"),
            (pl.col("_q3") + 1.5 * pl.col("_iqr")).alias("_fence_hi"),
        )
    )
    return (
        df.join(stats, on=group_cols, how="left")
        .with_columns(
            (
                (pl.col(value_col) < pl.col("_fence_lo"))
                | (pl.col(value_col) > pl.col("_fence_hi"))
            ).alias("is_outlier")
        )
        .drop(["_q1", "_q3", "_iqr", "_fence_lo", "_fence_hi"])
    )


def detect_missing_gaps(
    df: pl.DataFrame,
    group_cols: list[str] = ["asset_id", "metric"],
    time_col: str = "event_time",
    threshold_s: float = DEFAULT_MISSING_GAP_THRESHOLD_S,
) -> pl.DataFrame:
    """스트림(기본: asset_id, metric)별로 연속된 두 레코드의 시간 간격이 threshold_s를
    넘는 구간을 결측으로 본다. 반환: group_cols + gap_start, gap_end, gap_seconds.
    """
    ordered = df.sort(group_cols + [time_col])
    with_prev = ordered.with_columns(
        pl.col(time_col).shift(1).over(group_cols).alias("_prev_time")
    ).with_columns(
        (pl.col(time_col) - pl.col("_prev_time")).dt.total_milliseconds().alias("_gap_ms")
    )
    gaps = with_prev.filter(pl.col("_gap_ms") > threshold_s * 1000)
    return gaps.select(
        *group_cols,
        pl.col("_prev_time").alias("gap_start"),
        pl.col(time_col).alias("gap_end"),
        (pl.col("_gap_ms") / 1000).alias("gap_seconds"),
    )


def detect_late_arrivals(
    df: pl.DataFrame,
    event_time_col: str = "event_time",
    ingest_time_col: str = "ingest_time",
    threshold_s: float = DEFAULT_LATE_ARRIVAL_THRESHOLD_S,
) -> pl.DataFrame:
    """ingest_time - event_time이 threshold_s를 넘는 행(늦게 도착한 데이터)을 추려낸다."""
    with_lag = df.with_columns(
        (pl.col(ingest_time_col) - pl.col(event_time_col))
        .dt.total_milliseconds()
        .__truediv__(1000)
        .alias("ingest_lag_s")
    )
    return with_lag.filter(pl.col("ingest_lag_s") > threshold_s)
