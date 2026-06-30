"""MinIO(S3-compatible) 클라이언트 헬퍼."""

import os
from datetime import date

import boto3
from botocore.config import Config

BUCKET = os.environ.get("MINIO_BUCKET", "lakehouse")


def s3_client():
    host = os.environ.get("MINIO_HOST", "localhost")
    port = os.environ.get("MINIO_PORT", "9000")
    return boto3.client(
        "s3",
        endpoint_url=f"http://{host}:{port}",
        aws_access_key_id=os.environ.get("MINIO_ROOT_USER", "platform"),
        aws_secret_access_key=os.environ.get("MINIO_ROOT_PASSWORD", "platform123"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(s3) -> None:
    """버킷이 없으면 생성한다."""
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception:
        s3.create_bucket(Bucket=BUCKET)


# ── 파티션 키 ──────────────────────────────────────────────────────────────────
# 날짜 파티셔닝: bronze/year=YYYY/month=MM/day=DD/readings.parquet
# 같은 날짜를 재처리하면 동일 키에 덮어쓴다 — 파티션 덮어쓰기 = 멱등성 보장.

def bronze_key(d: date) -> str:
    return f"bronze/year={d.year}/month={d.month:02d}/day={d.day:02d}/readings.parquet"


def silver_key(d: date) -> str:
    return f"silver/year={d.year}/month={d.month:02d}/day={d.day:02d}/readings_clean.parquet"


def gold_key() -> str:
    return "gold/daily_stats.parquet"


def duckdb_s3_secret_sql() -> str:
    """DuckDB httpfs가 MinIO를 읽도록 SECRET을 생성하는 SQL."""
    host = os.environ.get("MINIO_HOST", "localhost")
    port = os.environ.get("MINIO_PORT", "9000")
    key_id = os.environ.get("MINIO_ROOT_USER", "platform")
    secret = os.environ.get("MINIO_ROOT_PASSWORD", "platform123")
    return f"""
        CREATE OR REPLACE SECRET minio (
            TYPE S3,
            KEY_ID '{key_id}',
            SECRET '{secret}',
            ENDPOINT '{host}:{port}',
            USE_SSL false,
            URL_STYLE 'path'
        )
    """
