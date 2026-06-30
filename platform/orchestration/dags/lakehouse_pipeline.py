"""S6 — Lakehouse 일별 배치 파이프라인 DAG.

S5 batch 모듈의 Bronze/Silver/Gold 함수를 Airflow로 오케스트레이션한다.

스케줄: 매일 00:30 UTC (전날치 데이터를 처리한다)
태스크 의존성: export_bronze >> transform_silver >> aggregate_gold

멱등성 설계:
  - export_bronze: ds(=execution_date) 고정 → 동일 S3 키 덮어쓰기
  - transform_silver: 동일 Bronze 파일 읽기 → 동일 Silver 파일 덮어쓰기
  - aggregate_gold: 모든 Silver 파일 읽어 Gold 재계산 → 항상 덮어쓰기
  같은 execution_date로 재실행해도 결과가 동일하다.

관측 가능성:
  - 각 태스크가 처리 건수·소요시간을 Airflow 로그에 기록하고 XCom으로 공유한다.
  - 실패 시 최대 3회 자동 재시도(5분 간격).

백필:
  catchup=True로 start_date 이후 모든 날짜를 자동 처리한다.
  max_active_runs=4 로 최대 4일치 병렬 처리.
"""

import logging
import os
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# S4 백필이 생성한 데이터의 시작 날짜 (로컬 환경에 따라 달라짐 — 환경변수로 덮어쓸 수 있음)
_BACKFILL_START_STR = os.environ.get("LAKEHOUSE_DAG_START_DATE", "2026-06-23")
BACKFILL_START = datetime.strptime(_BACKFILL_START_STR, "%Y-%m-%d")


# ── DB 연결 헬퍼 ──────────────────────────────────────────────────────────────

def _pg_connect():
    import psycopg2
    return psycopg2.connect(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


# ── 태스크 함수 ───────────────────────────────────────────────────────────────

def _export_bronze(ds: str, ti, **kwargs):
    """TimescaleDB -> Bronze Parquet (MinIO).

    ds: Airflow execution_date (YYYY-MM-DD). 이 날짜 하루치를 내보낸다.
    같은 ds로 재실행하면 동일 S3 키를 덮어써 멱등성을 보장한다.
    """
    from datetime import date
    from batch._s3 import ensure_bucket, s3_client
    from batch.bronze import export_day
    from batch.metrics import push_batch_result

    d = date.fromisoformat(ds)
    log.info("[bronze] 시작: 처리 날짜=%s", ds)
    t0 = time.perf_counter()

    try:
        pg = _pg_connect()
        s3 = s3_client()
        ensure_bucket(s3)
        try:
            n = export_day(pg, s3, d)
        finally:
            pg.close()
    except Exception:
        push_batch_result("lakehouse_daily", "export_bronze", success=False)
        raise

    elapsed = time.perf_counter() - t0
    log.info("[bronze] 완료: %s행, %.2fs", f"{n:,}", elapsed)

    ti.xcom_push(key="row_count", value=n)
    ti.xcom_push(key="elapsed_s", value=round(elapsed, 2))
    push_batch_result("lakehouse_daily", "export_bronze", success=True, row_count=n, elapsed_s=elapsed)
    return n


def _transform_silver(ds: str, ti, **kwargs):
    """Bronze Parquet -> Silver Parquet (Polars IQR 이상치 + 수집 지연).

    같은 ds로 재실행하면 동일 Bronze 파일을 읽어 동일 Silver 파일을 덮어쓴다.
    """
    from datetime import date
    from batch._s3 import ensure_bucket, s3_client
    from batch.silver import transform_day
    from batch.metrics import push_batch_result

    d = date.fromisoformat(ds)
    log.info("[silver] 시작: 처리 날짜=%s", ds)
    t0 = time.perf_counter()

    try:
        s3 = s3_client()
        ensure_bucket(s3)
        n = transform_day(s3, d)
    except Exception:
        push_batch_result("lakehouse_daily", "transform_silver", success=False)
        raise

    elapsed = time.perf_counter() - t0

    log.info("[silver] 완료: %s행, %.2fs", f"{n:,}", elapsed)
    ti.xcom_push(key="row_count", value=n)
    ti.xcom_push(key="elapsed_s", value=round(elapsed, 2))
    push_batch_result("lakehouse_daily", "transform_silver", success=True, row_count=n, elapsed_s=elapsed)
    return n


def _aggregate_gold(ds: str, ti, **kwargs):
    """Silver 전체 -> Gold 일별 집계 (DuckDB httpfs).

    Gold는 전체 Silver를 읽어 재계산한다. 같은 ds로 재실행해도
    입력(Silver)이 같으면 출력(Gold)이 동일하다 — 멱등성 보장.
    """
    import io
    import duckdb
    import pyarrow.parquet as pq
    from batch._s3 import BUCKET, duckdb_s3_secret_sql, ensure_bucket, gold_key, s3_client
    from batch.metrics import push_batch_result

    log.info("[gold] 시작: execution_date=%s (전체 Silver 재집계)", ds)
    t0 = time.perf_counter()

    try:
        s3 = s3_client()
        ensure_bucket(s3)

        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="silver/")
        silver_keys_list = sorted(obj["Key"] for obj in resp.get("Contents", []))
        if not silver_keys_list:
            log.warning("[gold] Silver 파일 없음 — 스킵")
            ti.xcom_push(key="row_count", value=0)
            push_batch_result("lakehouse_daily", "aggregate_gold", success=True, row_count=0)
            return 0

        log.info("[gold] Silver 파일 %d개 집계 중...", len(silver_keys_list))
        conn = duckdb.connect()
        # INSTALL은 캐시가 없는 새 환경(예: 이미지 재빌드 직후)에서 httpfs 확장을 내려받는다 —
        # LOAD만 호출하면 이 duckdb 버전은 자동 설치를 하지 않고 "Install it first" 에러를 낸다.
        # 이미 설치돼 있으면 캐시를 그대로 쓰므로 매번 호출해도 비용이 거의 없다.
        conn.execute("INSTALL httpfs")
        conn.execute("LOAD httpfs")
        conn.execute(duckdb_s3_secret_sql())

        silver_paths = ", ".join(f"'s3://{BUCKET}/{k}'" for k in silver_keys_list)
        result = conn.execute(f"""
            SELECT
                CAST(event_time AS DATE)         AS day,
                asset_id, asset_type, metric, unit,
                COUNT(*)                          AS n_readings,
                AVG(value)                        AS avg_value,
                MIN(value)                        AS min_value,
                MAX(value)                        AS max_value,
                STDDEV(value)                     AS std_value,
                SUM(CAST(is_outlier AS INTEGER))  AS n_outliers,
                AVG(ingest_lag_s)                 AS avg_ingest_lag_s
            FROM read_parquet([{silver_paths}])
            GROUP BY 1, 2, 3, 4, 5
            ORDER BY 1, 2, 4
        """).to_arrow_table()
        conn.close()

        buf = io.BytesIO()
        pq.write_table(result, buf, compression="snappy")
        buf.seek(0)
        s3.put_object(Bucket=BUCKET, Key=gold_key(), Body=buf.getvalue())
    except Exception:
        push_batch_result("lakehouse_daily", "aggregate_gold", success=False)
        raise

    elapsed = time.perf_counter() - t0
    n = result.num_rows
    log.info("[gold] 완료: %d개 (asset,metric,day) 집계행, %.2fs", n, elapsed)
    ti.xcom_push(key="row_count", value=n)
    ti.xcom_push(key="elapsed_s", value=round(elapsed, 2))
    push_batch_result("lakehouse_daily", "aggregate_gold", success=True, row_count=n, elapsed_s=elapsed)
    return n


# ── DAG 정의 ──────────────────────────────────────────────────────────────────

default_args = {
    "owner": "data-platform",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="lakehouse_daily",
    description=(
        "S5 메달리온 Lakehouse 일별 배치: "
        "Bronze(TSDB->Parquet) >> Silver(Polars 정제) >> Gold(DuckDB 집계)"
    ),
    schedule="30 0 * * *",      # 매일 00:30 UTC
    start_date=BACKFILL_START,
    catchup=True,                # start_date 이후 모든 날짜 자동 백필
    max_active_runs=4,           # 백필 시 4일치 병렬 처리
    default_args=default_args,
    tags=["lakehouse", "s5", "s6", "batch"],
) as dag:

    export_bronze = PythonOperator(
        task_id="export_bronze",
        python_callable=_export_bronze,
        doc_md="TimescaleDB → Bronze Parquet (MinIO). ds 날짜 하루치. 멱등: 동일 S3 키 덮어쓰기.",
    )

    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=_transform_silver,
        doc_md="Bronze → Silver (Polars IQR 이상치 플래그 + ingest_lag_s). 멱등: 동일 S3 키 덮어쓰기.",
    )

    aggregate_gold = PythonOperator(
        task_id="aggregate_gold",
        python_callable=_aggregate_gold,
        doc_md="Silver 전체 → Gold 일별 집계 (DuckDB httpfs). 전체 재계산으로 멱등성 보장.",
    )

    export_bronze >> transform_silver >> aggregate_gold
