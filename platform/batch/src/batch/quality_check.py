"""S8 운영 데이터 품질 체크 — 최근 TimescaleDB 데이터의 결측/이상치/지연 도착을 정기 점검.

batch.quality의 판정 함수(S5 Silver와 공유)를 "최근 N분간 적재된 readings"에 적용해서
탐지·로그·웹훅 알림·Pushgateway 메트릭 기록까지만 한다. 절대 자동으로 값을 고치거나
행을 지우지 않는다 — ADR-0011: Reading은 불변이어야 데이터 신뢰성(감사 가능성)이
유지되고, "이게 진짜 이상값인지 설비 고장 신호인지"는 결국 운영자가 판단할 몫이다.
탐지·기록까지가 이 잡의 책임이고, 그 다음은 사람이 한다.
"""

import logging
import os
import time
from datetime import datetime, timedelta, timezone

import polars as pl
import psycopg2
import requests

from .metrics import push_batch_result
from .quality import (
    DEFAULT_LATE_ARRIVAL_THRESHOLD_S,
    DEFAULT_MISSING_GAP_THRESHOLD_S,
    detect_late_arrivals,
    detect_missing_gaps,
    flag_outliers,
)

log = logging.getLogger(__name__)

LOOKBACK_MINUTES = int(os.environ.get("QUALITY_CHECK_LOOKBACK_MINUTES", "30"))
WEBHOOK_URL = os.environ.get("QUALITY_ALERT_WEBHOOK_URL")  # 미설정 시 로그 알림만


def _pg_connect():
    return psycopg2.connect(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


def fetch_recent_readings(conn, lookback_minutes: int = LOOKBACK_MINUTES) -> pl.DataFrame:
    """최근 lookback_minutes분간(event_time 기준) 적재된 readings를 읽어온다."""
    since = datetime.now(timezone.utc) - timedelta(minutes=lookback_minutes)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT asset_id, metric, value, event_time, ingest_time
            FROM readings
            WHERE event_time >= %s
            ORDER BY asset_id, metric, event_time
            """,
            (since,),
        )
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]
    return pl.DataFrame(rows, schema=cols, orient="row")


def _alert(message: str) -> None:
    """로그 알림은 항상, 웹훅은 QUALITY_ALERT_WEBHOOK_URL이 설정된 경우에만 추가로 보낸다."""
    log.warning("[data-quality] %s", message)
    if not WEBHOOK_URL:
        return
    try:
        requests.post(WEBHOOK_URL, json={"text": f"[data-quality] {message}"}, timeout=5)
    except Exception as e:  # noqa: BLE001 - 알림 실패가 점검 잡 자체를 죽이면 안 됨
        log.warning("[data-quality] 웹훅 전송 실패(무시): %s", e)


def run(lookback_minutes: int = LOOKBACK_MINUTES) -> dict:
    """품질 체크 1회 실행. 발견 건수를 dict로 반환한다(테스트/Airflow XCom에서 사용)."""
    t0 = time.perf_counter()
    conn = _pg_connect()
    try:
        df = fetch_recent_readings(conn, lookback_minutes)
    finally:
        conn.close()

    if df.is_empty():
        elapsed = time.perf_counter() - t0
        log.info("[data-quality] 최근 %d분간 적재된 레코드 없음 — 점검 스킵", lookback_minutes)
        push_batch_result(
            "data_quality_check", "quality_check", success=True, row_count=0, elapsed_s=elapsed,
            extra={
                "quality_check_gaps_total": ("최근 점검에서 발견한 결측 구간 수", 0),
                "quality_check_outliers_total": ("최근 점검에서 발견한 이상치 수", 0),
                "quality_check_late_arrivals_total": ("최근 점검에서 발견한 지연 도착 수", 0),
            },
        )
        return {"checked_rows": 0, "n_gaps": 0, "n_outliers": 0, "n_late": 0}

    gaps = detect_missing_gaps(df, threshold_s=DEFAULT_MISSING_GAP_THRESHOLD_S)
    outliers = flag_outliers(df).filter(pl.col("is_outlier"))
    late = detect_late_arrivals(df, threshold_s=DEFAULT_LATE_ARRIVAL_THRESHOLD_S)

    if gaps.height:
        _alert(
            f"결측 구간 {gaps.height}건 발견 "
            f"(최근 {lookback_minutes}분, 임계값 {DEFAULT_MISSING_GAP_THRESHOLD_S}초)"
        )
    if outliers.height:
        _alert(f"이상치 {outliers.height}건 발견 (최근 {lookback_minutes}분, IQR 1.5x)")
    if late.height:
        _alert(
            f"지연 도착 {late.height}건 발견 "
            f"(최근 {lookback_minutes}분, 임계값 {DEFAULT_LATE_ARRIVAL_THRESHOLD_S}초)"
        )

    elapsed = time.perf_counter() - t0
    result = {
        "checked_rows": df.height,
        "n_gaps": gaps.height,
        "n_outliers": outliers.height,
        "n_late": late.height,
    }
    log.info("[data-quality] 완료: %s, %.2fs", result, elapsed)

    push_batch_result(
        "data_quality_check", "quality_check", success=True, row_count=df.height, elapsed_s=elapsed,
        extra={
            "quality_check_gaps_total": ("최근 점검에서 발견한 결측 구간 수", gaps.height),
            "quality_check_outliers_total": ("최근 점검에서 발견한 이상치 수", outliers.height),
            "quality_check_late_arrivals_total": ("최근 점검에서 발견한 지연 도착 수", late.height),
        },
    )
    return result


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
