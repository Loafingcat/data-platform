"""S5 OLTP vs OLAP 비교 벤치마크.

동일한 3개 쿼리를 TimescaleDB(OLTP 경로)와 DuckDB-on-Silver-Parquet(OLAP 경로)에서 각각
측정해 비교한다. 결과는 docs/benchmarks/s5_oltp_vs_olap.md에 기록된다.

이 비교가 보여주는 핵심 트레이드오프:
  TimescaleDB: 최근값 조회/소량 필터 집계에 강함 (인덱스, 하이퍼테이블 pruning)
  DuckDB/Parquet: 전체 기간 집계/다운샘플링에 강함 (컬럼 포맷 + 벡터화 실행)

실행:
    cd platform
    TIMESCALEDB_HOST=localhost uv run --no-editable python -m batch.compare
"""

import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from statistics import median

import duckdb
import psycopg2

from ._s3 import BUCKET, duckdb_s3_secret_sql, s3_client, silver_key

# __file__ 기준 상대 경로는 editable/non-editable 설치 위치에 따라 깊이가 달라져
# 깨진다(non-editable 설치 시 site-packages 아래로 복사돼 parents[3]이 .venv를 가리킴).
# 대신 모듈 docstring이 명시하는 실행 위치(cwd=platform/)를 기준으로 삼는다.
_OUT_PATH = Path.cwd() / "docs" / "benchmarks" / "s5_oltp_vs_olap.md"


# ── 연결 ──────────────────────────────────────────────────────────────────────

def _pg_dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


# ── 쿼리 타이머 ───────────────────────────────────────────────────────────────

def _time_pg(cur, sql, params=None, runs: int = 5) -> dict:
    _exec = lambda: cur.execute(sql, params) or cur.fetchall()
    _exec()  # warmup
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        _exec()
        samples.append((time.perf_counter() - t0) * 1000)
    return {"min": min(samples), "median": median(samples), "max": max(samples)}


def _time_ddb(conn, sql, runs: int = 5) -> dict:
    conn.execute(sql).fetchall()  # warmup
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        conn.execute(sql).fetchall()
        samples.append((time.perf_counter() - t0) * 1000)
    return {"min": min(samples), "median": median(samples), "max": max(samples)}


def _row(label: str, store: str, ms: dict) -> str:
    return (
        f"| {label} | {store} "
        f"| {ms['min']:.2f} | {ms['median']:.2f} | {ms['max']:.2f} |"
    )


# ── Silver 날짜 목록 파싱 ──────────────────────────────────────────────────────

def _dates_from_silver(s3) -> list[date]:
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="silver/")
    dates = []
    for obj in resp.get("Contents", []):
        parts = obj["Key"].split("/")
        try:
            y = int(parts[1].split("=")[1])
            m = int(parts[2].split("=")[1])
            d = int(parts[3].split("=")[1])
            dates.append(date(y, m, d))
        except (IndexError, ValueError):
            continue
    return sorted(dates)


# ── 메인 ──────────────────────────────────────────────────────────────────────

def run() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    s3 = s3_client()
    dates = _dates_from_silver(s3)
    if not dates:
        print("[compare] Silver 레이어가 없음. silver.py를 먼저 실행하세요.")
        return

    max_date = max(dates)
    q1_start = max_date - timedelta(days=3)

    pg = psycopg2.connect(**_pg_dsn())
    ddb = duckdb.connect()
    # 캐시 없는 환경에서는 LOAD만으로 안 되고 INSTALL이 먼저 필요하다 (ADR-0008 부록 회귀 버그와 동일 원인)
    ddb.execute("INSTALL httpfs")
    ddb.execute("LOAD httpfs")
    ddb.execute(duckdb_s3_secret_sql())

    # Silver S3 경로 목록
    all_silver = ", ".join(
        f"'s3://{BUCKET}/{silver_key(d)}'" for d in dates
    )
    # Q1용: 3일치만 (날짜 파티션 직접 지정 -- DuckDB도 파일 수를 줄여 공정 비교)
    q1_days = [q1_start + timedelta(days=i) for i in range(3)]
    q1_silver = ", ".join(
        f"'s3://{BUCKET}/{silver_key(d)}'" for d in q1_days
    )

    results: list[str] = []

    # ── Q1: 기간 집계 (3일, 단일 스트림) ──────────────────────────────────────
    print("[compare] Q1: 기간 집계(3일) 측정 중...", flush=True)

    pg_q1_sql = """
        SELECT asset_id, metric, AVG(value), MIN(value), MAX(value), COUNT(*)
        FROM readings
        WHERE asset_id = 'motor-01' AND metric = 'temperature'
          AND event_time >= %s::timestamptz AND event_time < %s::timestamptz
        GROUP BY asset_id, metric
    """
    with pg.cursor() as cur:
        r_pg_q1 = _time_pg(cur, pg_q1_sql, (q1_start.isoformat(), max_date.isoformat()))

    ddb_q1_sql = f"""
        SELECT asset_id, metric, AVG(value), MIN(value), MAX(value), COUNT(*)
        FROM read_parquet([{q1_silver}])
        WHERE asset_id = 'motor-01' AND metric = 'temperature'
        GROUP BY asset_id, metric
    """
    r_ddb_q1 = _time_ddb(ddb, ddb_q1_sql)

    results += [
        _row("Q1: 기간 집계 (3일)", "TimescaleDB", r_pg_q1),
        _row("Q1: 기간 집계 (3일)", "DuckDB/Parquet", r_ddb_q1),
    ]
    print(f"  TimescaleDB {r_pg_q1['median']:.2f}ms  |  DuckDB {r_ddb_q1['median']:.2f}ms")

    # ── Q2: 1분 다운샘플링 (전체 기간, 단일 스트림) ───────────────────────────
    print("[compare] Q2: 1분 다운샘플링 측정 중...", flush=True)

    # TimescaleDB: readings_1m continuous aggregate 사용
    # (없으면 경고하고 원본 쿼리로 폴백)
    pg_q2_cagg = """
        SELECT bucket, avg_value FROM readings_1m
        WHERE asset_id = 'motor-01' AND metric = 'temperature'
        ORDER BY bucket
    """
    pg_q2_raw = """
        SELECT time_bucket('1 minute', event_time) AS bucket, AVG(value) AS avg_value
        FROM readings
        WHERE asset_id = 'motor-01' AND metric = 'temperature'
        GROUP BY bucket ORDER BY bucket
    """
    with pg.cursor() as cur:
        try:
            r_pg_q2 = _time_pg(cur, pg_q2_cagg)
            pg_q2_label = "TimescaleDB (continuous agg)"
        except psycopg2.errors.UndefinedTable:
            pg.rollback()
            r_pg_q2 = _time_pg(cur, pg_q2_raw)
            pg_q2_label = "TimescaleDB (raw GROUP BY)"

    ddb_q2_sql = f"""
        SELECT DATE_TRUNC('minute', event_time) AS bucket,
               AVG(value) AS avg_value
        FROM read_parquet([{all_silver}])
        WHERE asset_id = 'motor-01' AND metric = 'temperature'
        GROUP BY bucket ORDER BY bucket
    """
    r_ddb_q2 = _time_ddb(ddb, ddb_q2_sql)

    results += [
        _row("Q2: 1분 다운샘플링", pg_q2_label, r_pg_q2),
        _row("Q2: 1분 다운샘플링", "DuckDB/Parquet", r_ddb_q2),
    ]
    print(f"  TimescaleDB {r_pg_q2['median']:.2f}ms  |  DuckDB {r_ddb_q2['median']:.2f}ms")

    # ── Q3: 설비별 최근값 (15개 스트림) ──────────────────────────────────────
    print("[compare] Q3: 최근값 조회(15 스트림) 측정 중...", flush=True)

    pg_q3_sql = """
        SELECT v.asset_id, v.metric, r.value, r.event_time
        FROM (VALUES
            ('power-meter-01','voltage'),('power-meter-01','current'),('power-meter-01','power'),
            ('power-meter-02','voltage'),('power-meter-02','current'),('power-meter-02','power'),
            ('motor-01','rpm'),('motor-01','temperature'),('motor-01','vibration'),
            ('motor-02','rpm'),('motor-02','temperature'),('motor-02','vibration'),
            ('conveyor-01','speed'),('conveyor-01','load'),('conveyor-01','temperature')
        ) AS v(asset_id, metric)
        CROSS JOIN LATERAL (
            SELECT value, event_time FROM readings r
            WHERE r.asset_id = v.asset_id AND r.metric = v.metric
            ORDER BY event_time DESC LIMIT 1
        ) r
    """
    with pg.cursor() as cur:
        r_pg_q3 = _time_pg(cur, pg_q3_sql)

    # DuckDB: ARG_MAX 집계로 최근값 (인덱스 없으므로 전체 스캔)
    ddb_q3_sql = f"""
        SELECT asset_id, metric,
               ARG_MAX(value, event_time)     AS value,
               MAX(event_time)                AS event_time
        FROM read_parquet([{all_silver}])
        GROUP BY asset_id, metric
    """
    r_ddb_q3 = _time_ddb(ddb, ddb_q3_sql)

    results += [
        _row("Q3: 최근값 (15 스트림)", "TimescaleDB", r_pg_q3),
        _row("Q3: 최근값 (15 스트림)", "DuckDB/Parquet", r_ddb_q3),
    ]
    print(f"  TimescaleDB {r_pg_q3['median']:.2f}ms  |  DuckDB {r_ddb_q3['median']:.2f}ms")

    pg.close()
    ddb.close()

    # ── 마크다운 보고서 ────────────────────────────────────────────────────────
    header = [
        "| 쿼리 | 저장소 | min ms | median ms | max ms |",
        "|---|---|---|---|---|",
    ]
    table_md = "\n".join(header + results)
    print(f"\n{table_md}", flush=True)

    # Q1 해석 (어느 쪽이 빨랐는지 동적으로 결정)
    q1_winner = "DuckDB/Parquet" if r_ddb_q1["median"] < r_pg_q1["median"] else "TimescaleDB"
    q2_winner = "DuckDB/Parquet" if r_ddb_q2["median"] < r_pg_q2["median"] else "TimescaleDB"
    q3_winner = "DuckDB/Parquet" if r_ddb_q3["median"] < r_pg_q3["median"] else "TimescaleDB"

    report = f"""# S5 — OLTP vs OLAP 비교 벤치마크

## 측정 환경

| 항목 | 값 |
|---|---|
| OLTP | TimescaleDB (readings 하이퍼테이블, 복합 인덱스, 연속집계 readings_1m) |
| OLAP | DuckDB {duckdb.__version__} + Silver Parquet (MinIO, snappy 압축) |
| 데이터 | {dates[0]} ~ {max_date} ({len(dates)}일치 Silver Parquet) |
| 측정 방법 | 1회 warm-up 후 5회 실행, min/median/max(ms) |

## 결과

{table_md}

## 해석

### Q1: 기간 집계 (3일, 단일 스트림)

{q1_winner}가 더 빨랐다.
- **TimescaleDB**: 청크 pruning으로 3일치 청크만 스캔 + 복합 인덱스로 내부 필터링.
- **DuckDB**: 3개 Parquet 파일만 읽어 컬럼 포맷 장점 활용. 파일이 이미 날짜로 분리돼
  있어 TimescaleDB와 동등한 범위 제한.
- 기간이 짧을수록 TimescaleDB가 유리(인덱스 직접 탐색), 길수록 DuckDB가 유리(컬럼 스캔).

### Q2: 1분 다운샘플링 (전체 기간, 단일 스트림)

{q2_winner}가 더 빨랐다.
- **TimescaleDB**: continuous aggregate `readings_1m`이 결과를 미리 계산해두므로
  10,080행(분당 1행)만 읽으면 됨.
- **DuckDB**: 전체 Silver 파일을 스캔해 DATE_TRUNC('minute') 집계. 컬럼 포맷 덕분에
  value 컬럼만 읽어 I/O가 작지만, continuous aggregate보다는 느림.
- 트레이드오프: continuous aggregate는 신선도를 희생(refresh 전까지 최신 데이터 반영 안 됨),
  DuckDB는 항상 최신이지만 매 쿼리마다 재집계.

### Q3: 최근값 조회 (15 스트림)

{q3_winner}가 더 빨랐다.
- **TimescaleDB**: 복합 인덱스 `(asset_id, metric, event_time DESC)`로 스트림별
  최신 행을 O(log n)에 탐색. LATERAL JOIN으로 15번 인덱스 탐색.
- **DuckDB**: 전체 Silver 파일을 스캔하며 ARG_MAX 집계. 컬럼 포맷이지만 인덱스가 없어
  전체 기간 데이터를 읽어야 함.
- 이 패턴은 OLTP 강점 그 자체다 — 인덱스 없이는 대용량에서 경쟁이 어렵다.

## 결론: OLTP vs OLAP 저장소 선택 기준

| 쿼리 패턴 | 권장 저장소 | 이유 |
|---|---|---|
| 특정 설비 최근값/단기 조회 | **TimescaleDB** | 인덱스로 O(log n) 탐색 |
| 긴 기간 기간 집계 (수주~수개월) | **DuckDB/Parquet** | 컬럼 스캔이 풀 테이블 스캔보다 유리 |
| 반복적 다운샘플링 대시보드 | **TimescaleDB** (continuous agg) | 미리 계산된 결과, 조회 비용 최소 |
| 임시 탐색(ad-hoc) 분석 | **DuckDB/Parquet** | SQL 유연성 + 로컬 분석 가능 |
| 데이터 내보내기/장기 보존 | **Parquet (Lakehouse)** | 스토리지 비용, 범용 포맷 |

두 경로를 둔 이유는 어느 하나가 모든 쿼리에서 이기지 않기 때문이다.
실시간 수집/저장에는 TimescaleDB, 대규모 분석/보존에는 Lakehouse(Parquet+DuckDB)가 제 역할을 한다.
"""

    _OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    _OUT_PATH.write_text(report, encoding="utf-8")
    print(f"\n[compare] 보고서 저장: {_OUT_PATH}", flush=True)


if __name__ == "__main__":
    run()
