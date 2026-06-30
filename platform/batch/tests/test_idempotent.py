"""DAG 멱등성 통합 테스트.

같은 날짜로 Bronze -> Silver 파이프라인을 두 번 실행해 결과가 동일한지 확인한다.
이것이 S6 DAG의 "같은 execution_date 재실행 = 동일 결과" 보장의 근거다.

전제: TimescaleDB와 MinIO가 localhost에서 기동 중이고 readings 테이블에 데이터가 있어야 한다.
없으면 pytest.skip()으로 자동 건너뛴다.

실행:
    cd platform
    TIMESCALEDB_HOST=localhost uv run --no-editable pytest batch/tests/test_idempotent.py -v
"""

import io
import os
from datetime import date

import psycopg2
import pytest

from batch._s3 import BUCKET, bronze_key, s3_client, silver_key
from batch.bronze import export_day
from batch.silver import transform_day


@pytest.fixture(scope="module")
def services():
    """MinIO + TimescaleDB가 모두 가용한지 확인. 아니면 스킵."""
    try:
        s3 = s3_client()
        s3.list_buckets()
    except Exception as e:
        pytest.skip(f"MinIO 연결 불가: {e}")

    try:
        conn = psycopg2.connect(
            host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
            port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
            dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
            user=os.environ.get("TIMESCALEDB_USER", "platform"),
            password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
        )
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM readings")
            count = cur.fetchone()[0]
        conn.close()
        if count == 0:
            pytest.skip("readings 테이블이 비어 있음 — backfill.py를 먼저 실행하세요")
    except Exception as e:
        pytest.skip(f"TimescaleDB 연결 불가: {e}")

    return True


@pytest.fixture(scope="module")
def test_date(services):
    """readings에 실제로 데이터가 있는 날짜를 1개 고른다."""
    conn = psycopg2.connect(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )
    with conn.cursor() as cur:
        cur.execute("SELECT MIN(event_time::date) FROM readings")
        d = cur.fetchone()[0]
    conn.close()
    return d


def _read_s3_parquet(s3, key: str):
    """S3에서 Parquet 파일을 읽어 polars DataFrame으로 반환."""
    import polars as pl
    data = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return pl.read_parquet(io.BytesIO(data))


# ── 실제 테스트 ───────────────────────────────────────────────────────────────

def test_bronze_idempotent(test_date):
    """Bronze를 같은 날짜로 2번 실행 → 파일 크기·행 수·내용이 동일해야 한다."""
    d = test_date
    s3 = s3_client()
    conn = psycopg2.connect(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )

    try:
        export_day(conn, s3, d)
        df1 = _read_s3_parquet(s3, bronze_key(d))

        export_day(conn, s3, d)
        df2 = _read_s3_parquet(s3, bronze_key(d))
    finally:
        conn.close()

    assert df1.shape == df2.shape, f"행 수 불일치: {df1.shape} vs {df2.shape}"
    assert df1.equals(df2), "Bronze 2회 실행 결과가 다름 — 멱등성 위반"


def test_silver_idempotent(test_date):
    """Silver를 같은 날짜로 2번 실행 → 파일 크기·행 수·내용이 동일해야 한다."""
    d = test_date
    s3 = s3_client()

    # Bronze가 이미 있어야 Silver를 실행할 수 있다
    try:
        s3.head_object(Bucket=BUCKET, Key=bronze_key(d))
    except Exception:
        conn = psycopg2.connect(
            host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
            port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
            dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
            user=os.environ.get("TIMESCALEDB_USER", "platform"),
            password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
        )
        export_day(conn, s3, d)
        conn.close()

    transform_day(s3, d)
    df1 = _read_s3_parquet(s3, silver_key(d))

    transform_day(s3, d)
    df2 = _read_s3_parquet(s3, silver_key(d))

    assert df1.shape == df2.shape, f"행 수 불일치: {df1.shape} vs {df2.shape}"
    assert df1.equals(df2), "Silver 2회 실행 결과가 다름 — 멱등성 위반"


def test_silver_adds_expected_columns(test_date):
    """Silver 파일이 Bronze에 없는 파생 컬럼(ingest_lag_s, is_outlier)을 포함해야 한다."""
    import polars as pl
    d = test_date
    s3 = s3_client()

    try:
        df = _read_s3_parquet(s3, silver_key(d))
    except Exception:
        pytest.skip("Silver 파일 없음 — 이전 테스트를 먼저 실행하세요")

    assert "ingest_lag_s" in df.columns, "ingest_lag_s 컬럼 없음"
    assert "is_outlier" in df.columns, "is_outlier 컬럼 없음"
    assert df["is_outlier"].dtype == pl.Boolean, "is_outlier 가 Boolean이 아님"
