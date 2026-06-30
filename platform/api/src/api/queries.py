"""SQL 쿼리. asset_id/metric/start/end는 호출 전에 검증되어 있다고 가정한다
(validation.py). bucket_seconds는 downsample.choose_bucket_seconds()가 고정된
"nice interval" 목록에서 고른 값만 들어오므로 f-string으로 꽂아도 안전하다 —
사용자가 직접 주는 문자열이 아니다.
"""

from datetime import datetime


def fetch_readings_page(
    cur, asset_id: str, metric: str, start: datetime, end: datetime,
    limit: int, cursor: datetime | None,
) -> list[tuple]:
    """event_time 기준 keyset(cursor) 페이지네이션.

    OFFSET 페이지네이션은 뒤쪽 페이지일수록 앞 행을 다 스캔해야 해서 대용량
    시계열에는 부적합하다(절대 규칙 6: 대용량 가정). 대신 "마지막으로 받은
    event_time보다 큰 것부터"로 다음 페이지를 구한다 — 인덱스
    (asset_id, metric, event_time)를 그대로 타는 시킹(seek) 방식이다.

    limit+1행을 읽어, 실제로 다음 페이지가 있는지(즉 limit개를 꽉 채우고도
    남는 행이 있는지)를 추가 COUNT 쿼리 없이 판단한다.

    구간의 시작(start)은 포함, cursor는 "이미 받은 마지막 행"이므로 제외한다 —
    둘 다 그냥 ">"로 처리하면 매 첫 페이지에서 event_time == start인 행이
    누락된다(이미 한 번 그렇게 버그가 났었다).
    """
    if cursor is not None:
        lower_clause, lower_val = "event_time > %s", cursor
    else:
        lower_clause, lower_val = "event_time >= %s", start

    cur.execute(
        f"""
        SELECT event_time, ingest_time, value, unit, quality
        FROM readings
        WHERE asset_id = %s AND metric = %s
          AND {lower_clause} AND event_time < %s
        ORDER BY event_time ASC
        LIMIT %s
        """,
        (asset_id, metric, lower_val, end, limit + 1),
    )
    return cur.fetchall()


def fetch_latest(cur, asset_id: str, metric: str | None) -> list[tuple]:
    """asset_id의 최신값 — metric을 주면 그 스트림 1개, 안 주면 설비의 모든 metric.

    DISTINCT ON (metric) ... ORDER BY metric, event_time DESC 는 (asset_id, metric,
    event_time DESC) 인덱스를 그룹별로 한 번씩만 훑는다 — S4에서 측정한
    "설비별 최근값" 쿼리 패턴과 동일하다.
    """
    if metric is not None:
        cur.execute(
            """
            SELECT metric, value, unit, event_time, ingest_time
            FROM readings
            WHERE asset_id = %s AND metric = %s
            ORDER BY event_time DESC
            LIMIT 1
            """,
            (asset_id, metric),
        )
    else:
        cur.execute(
            """
            SELECT DISTINCT ON (metric) metric, value, unit, event_time, ingest_time
            FROM readings
            WHERE asset_id = %s
            ORDER BY metric, event_time DESC
            """,
            (asset_id,),
        )
    return cur.fetchall()


def fetch_aggregate(
    cur, asset_id: str, metric: str, start: datetime, end: datetime, bucket_seconds: int,
) -> list[tuple]:
    cur.execute(
        f"""
        SELECT time_bucket(INTERVAL '{bucket_seconds} seconds', event_time) AS bucket,
               AVG(value), MIN(value), MAX(value), COUNT(*)
        FROM readings
        WHERE asset_id = %s AND metric = %s
          AND event_time >= %s AND event_time < %s
        GROUP BY bucket
        ORDER BY bucket
        """,
        (asset_id, metric, start, end),
    )
    return cur.fetchall()
