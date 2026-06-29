"""S4: 대표 쿼리 3종의 지연을 실측한다 (절대 규칙 6).

각 쿼리는 1회 warm-up(캐시에 올리기) 후 5회 측정해서 min/median/max를 기록한다.
실행: `uv run --no-editable python -m storage.benchmark` (TimescaleDB가 떠 있어야 함).
출력은 사람이 읽기 쉬운 표 + docs/benchmarks/에 붙여넣을 마크다운을 함께 찍는다.
"""

import os
import statistics
import sys
import time

import psycopg2


def _dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


SINGLE_LATEST_VALUE_SQL = """
    SELECT value, event_time FROM readings
    WHERE asset_id = 'motor-01' AND metric = 'temperature'
    ORDER BY event_time DESC LIMIT 1
"""

LATEST_VALUE_SQL = """
    SELECT v.asset_id, v.metric, r.value, r.event_time
    FROM (VALUES
        ('power-meter-01','voltage'), ('power-meter-01','current'), ('power-meter-01','power'),
        ('power-meter-02','voltage'), ('power-meter-02','current'), ('power-meter-02','power'),
        ('motor-01','rpm'), ('motor-01','temperature'), ('motor-01','vibration'),
        ('motor-02','rpm'), ('motor-02','temperature'), ('motor-02','vibration'),
        ('conveyor-01','speed'), ('conveyor-01','load'), ('conveyor-01','temperature')
    ) AS v(asset_id, metric)
    CROSS JOIN LATERAL (
        SELECT value, event_time FROM readings r
        WHERE r.asset_id = v.asset_id AND r.metric = v.metric
        ORDER BY event_time DESC LIMIT 1
    ) r
"""

PERIOD_AGG_3D_SQL = """
    SELECT asset_id, metric, AVG(value), MIN(value), MAX(value), COUNT(*)
    FROM readings
    WHERE asset_id = 'motor-01' AND metric = 'temperature'
      AND event_time >= (SELECT MAX(event_time) - INTERVAL '3 days' FROM readings)
    GROUP BY asset_id, metric
"""

PERIOD_AGG_7D_SQL = """
    SELECT asset_id, metric, AVG(value), MIN(value), MAX(value), COUNT(*)
    FROM readings
    WHERE asset_id = 'motor-01' AND metric = 'temperature'
    GROUP BY asset_id, metric
"""

DOWNSAMPLE_RAW_SQL = """
    SELECT time_bucket('1 minute', event_time) AS bucket, AVG(value)
    FROM readings
    WHERE asset_id = 'motor-01' AND metric = 'temperature'
    GROUP BY bucket
    ORDER BY bucket
"""

DOWNSAMPLE_CAGG_SQL = """
    SELECT bucket, avg_value
    FROM readings_1m
    WHERE asset_id = 'motor-01' AND metric = 'temperature'
    ORDER BY bucket
"""

DROP_LATEST_VALUE_INDEX = "DROP INDEX IF EXISTS idx_readings_asset_metric_time"
CREATE_LATEST_VALUE_INDEX = (
    "CREATE INDEX idx_readings_asset_metric_time ON readings (asset_id, metric, event_time DESC)"
)

CREATE_CAGG = """
    CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1m
    WITH (timescaledb.continuous) AS
    SELECT time_bucket('1 minute', event_time) AS bucket,
           asset_id, metric,
           AVG(value) AS avg_value, MIN(value) AS min_value, MAX(value) AS max_value,
           COUNT(*) AS n
    FROM readings
    GROUP BY bucket, asset_id, metric
    WITH NO DATA
"""


def time_query(cur, sql: str, runs: int = 5) -> dict:
    cur.execute(sql)
    cur.fetchall()  # warm-up, 결과는 버린다

    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        cur.execute(sql)
        cur.fetchall()
        samples.append((time.perf_counter() - t0) * 1000)

    return {
        "min_ms": min(samples),
        "median_ms": statistics.median(samples),
        "max_ms": max(samples),
    }


def explain(cur, sql: str) -> str:
    cur.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql)
    return "\n".join(row[0] for row in cur.fetchall())


def explain_highlights(plan_text: str) -> str:
    """실제로 실행된 첫 청크 노드의 스캔 종류/필터 통계 + 최종 실행 시간만 보여준다 —
    TimescaleDB가 ChunkAppend로 여러 청크 후보를 펼쳐두지만 LIMIT 1이라 첫 노드 이후는
    전부 'never executed'로 남는다."""
    keywords = ("Index Scan", "Seq Scan", "Index Cond", "Filter", "Rows Removed")
    keep = []
    for line in plan_text.splitlines():
        if "never executed" in line:
            break  # 이 줄부터는 전부 실행되지 않은 청크 후보들
        if any(k in line for k in keywords):
            keep.append(line.strip())
    execution_time = next((l.strip() for l in plan_text.splitlines() if "Execution Time" in l), "")
    keep.append(execution_time)
    return "\n      ".join(keep)


def fmt(label: str, stats: dict) -> str:
    return (
        f"{label:42s} min={stats['min_ms']:8.2f}ms  "
        f"median={stats['median_ms']:8.2f}ms  max={stats['max_ms']:8.2f}ms"
    )


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # cp949 콘솔에서 —/→ 같은 문자가 깨지는 것 방지

    conn = psycopg2.connect(**_dsn())
    conn.autocommit = True
    cur = conn.cursor()

    print("=== Q1: 기간 집계 (motor-01/temperature) — chunk pruning 효과 ===")
    print(fmt("3일 범위 (7개 청크 중 일부만 스캔)", time_query(cur, PERIOD_AGG_3D_SQL)))
    print(fmt("7일 전체 범위 (모든 청크 스캔)", time_query(cur, PERIOD_AGG_7D_SQL)))

    print("\n=== Q3: 설비별 최근값 조회 (15개 스트림) — 인덱스 적용 전/후 ===")
    cur.execute(DROP_LATEST_VALUE_INDEX)
    print(fmt("인덱스 없음 (15개 스트림 LATERAL)", time_query(cur, LATEST_VALUE_SQL)))
    print("  [단일 스트림 EXPLAIN, 인덱스 없음]")
    print("      " + explain_highlights(explain(cur, SINGLE_LATEST_VALUE_SQL)))

    cur.execute(CREATE_LATEST_VALUE_INDEX)
    print(fmt("인덱스 적용 (15개 스트림 LATERAL)", time_query(cur, LATEST_VALUE_SQL)))
    print("  [단일 스트림 EXPLAIN, 인덱스 적용]")
    print("      " + explain_highlights(explain(cur, SINGLE_LATEST_VALUE_SQL)))

    print("\n=== Q2: 1초→1분 다운샘플링 (motor-01/temperature, 7일치) — 연속집계 적용 전/후 ===")
    print(fmt("연속집계 없음 (원본에서 직접 GROUP BY)", time_query(cur, DOWNSAMPLE_RAW_SQL, runs=3)))

    cur.execute(CREATE_CAGG)
    cur.execute(
        "CALL refresh_continuous_aggregate('readings_1m', NULL, NULL)"
    )
    print(fmt("연속집계 적용 (readings_1m 조회)", time_query(cur, DOWNSAMPLE_CAGG_SQL)))

    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
