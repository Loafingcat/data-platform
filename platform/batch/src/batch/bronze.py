"""S5 Bronze: TimescaleDB -> Parquet (MinIO).

하루치 readings를 TimescaleDB에서 읽어 Parquet(snappy 압축)으로 변환해 MinIO에 저장한다.

S3 키: bronze/year=YYYY/month=MM/day=DD/readings.parquet
같은 날짜를 재실행하면 파일을 덮어쓴다 -- 멱등성 보장(파티션 덮어쓰기 전략).

실행:
    cd platform
    TIMESCALEDB_HOST=localhost uv run --no-editable python -m batch.bronze
"""

import io
import os
import sys
import time
from datetime import date, timedelta

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq

from ._s3 import BUCKET, bronze_key, ensure_bucket, s3_client

_SCHEMA = pa.schema([
    ("event_time",  pa.timestamp("us", tz="UTC")),
    ("ingest_time", pa.timestamp("us", tz="UTC")),
    ("asset_id",    pa.string()),
    ("asset_type",  pa.string()),
    ("metric",      pa.string()),
    ("value",       pa.float64()),
    ("unit",        pa.string()),
    ("quality",     pa.string()),
])


def _dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


def export_day(pg_conn, s3, d: date) -> int:
    """하루치 readings를 Bronze Parquet으로 내보낸다. 행 수를 반환."""
    d_next = d + timedelta(days=1)
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT event_time AT TIME ZONE 'UTC',
                   ingest_time AT TIME ZONE 'UTC',
                   asset_id, asset_type, metric, value, unit, quality
            FROM readings
            WHERE event_time >= %s::timestamptz AND event_time < %s::timestamptz
            ORDER BY event_time, asset_id, metric
            """,
            (d.isoformat(), d_next.isoformat()),
        )
        rows = cur.fetchall()

    if not rows:
        return 0

    cols = list(zip(*rows))
    table = pa.table(
        {
            "event_time":  pa.array(cols[0], type=pa.timestamp("us", tz="UTC")),
            "ingest_time": pa.array(cols[1], type=pa.timestamp("us", tz="UTC")),
            "asset_id":    pa.array(cols[2], type=pa.string()),
            "asset_type":  pa.array(cols[3], type=pa.string()),
            "metric":      pa.array(cols[4], type=pa.string()),
            "value":       pa.array(cols[5], type=pa.float64()),
            "unit":        pa.array(cols[6], type=pa.string()),
            "quality":     pa.array(cols[7], type=pa.string()),
        },
        schema=_SCHEMA,
    )

    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    s3.put_object(Bucket=BUCKET, Key=bronze_key(d), Body=buf.getvalue())
    return len(rows)


def run() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    pg = psycopg2.connect(**_dsn())
    s3 = s3_client()
    ensure_bucket(s3)

    with pg.cursor() as cur:
        cur.execute(
            "SELECT MIN(event_time::date), MAX(event_time::date) FROM readings"
        )
        min_date, max_date = cur.fetchone()

    if min_date is None:
        print("[bronze] readings 테이블이 비어 있음 -- backfill.py를 먼저 실행하세요.")
        return

    days = [
        min_date + timedelta(days=i)
        for i in range((max_date - min_date).days + 1)
    ]
    print(
        f"[bronze] {min_date} ~ {max_date} ({len(days)}일) 내보내기 시작",
        flush=True,
    )

    t0 = time.time()
    total_rows = 0
    for i, d in enumerate(days, 1):
        n = export_day(pg, s3, d)
        total_rows += n
        elapsed = time.time() - t0
        print(
            f"[bronze] {d} -> {bronze_key(d)} ({n:,}행) "
            f"[{i}/{len(days)}] {elapsed:.1f}s",
            flush=True,
        )

    pg.close()
    print(
        f"[bronze] 완료: {total_rows:,}행, {len(days)}개 파일, "
        f"{time.time() - t0:.1f}s",
        flush=True,
    )


if __name__ == "__main__":
    run()
