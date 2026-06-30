"""S5 Gold: Silver Parquet -> 일별 집계 (DuckDB httpfs).

Silver 레이어의 Parquet 파일들을 DuckDB가 MinIO에서 직접 읽어
(asset_id, metric) x day 단위 통계를 계산한다.
결과는 gold/daily_stats.parquet 하나로 저장 -- 항상 덮어쓰기(멱등성 보장).

DuckDB httpfs가 MinIO에 직접 접근하므로 파일을 로컬로 내려받지 않아도 된다.
이것이 "데이터 레이크에서 직접 쿼리"하는 Lakehouse 패턴의 핵심 가치다.

실행:
    cd platform
    uv run --no-editable python -m batch.gold
"""

import io
import sys
import time

import duckdb
import pyarrow.parquet as pq

from ._s3 import BUCKET, duckdb_s3_secret_sql, ensure_bucket, gold_key, s3_client


def run() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    s3 = s3_client()
    ensure_bucket(s3)

    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="silver/")
    silver_keys = sorted(obj["Key"] for obj in resp.get("Contents", []))
    if not silver_keys:
        print("[gold] Silver 레이어가 비어 있음 -- silver.py를 먼저 실행하세요.")
        return

    print(f"[gold] Silver 파일 {len(silver_keys)}개 집계 중...", flush=True)
    t0 = time.time()

    conn = duckdb.connect()
    conn.execute("LOAD httpfs")
    conn.execute(duckdb_s3_secret_sql())

    silver_paths = ", ".join(f"'s3://{BUCKET}/{k}'" for k in silver_keys)

    result = conn.execute(f"""
        SELECT
            CAST(event_time AS DATE)         AS day,
            asset_id,
            asset_type,
            metric,
            unit,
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
    """).arrow()

    buf = io.BytesIO()
    pq.write_table(result, buf, compression="snappy")
    buf.seek(0)
    key = gold_key()
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())

    print(
        f"[gold] 완료: {result.num_rows}개 (asset,metric,day) 집계행 "
        f"-> {key}, {time.time() - t0:.1f}s",
        flush=True,
    )
    conn.close()


if __name__ == "__main__":
    run()
