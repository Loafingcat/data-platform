"""S7 API 통합 테스트 공통 픽스처.

TimescaleDB가 떠 있어야 한다(없으면 자동 skip). 다른 테스트(시뮬레이터가 채워둔
실제 데이터)와 절대 겹치지 않도록, 모든 테스트는 2000년대의 합성 구간에만
직접 INSERT/DELETE 한다 — 실제 운영 데이터를 건드리지 않는다.
"""

import os
from datetime import datetime, timezone

import psycopg2
import pytest
from fastapi.testclient import TestClient

TEST_ASSET_ID = "motor-01"
TEST_ASSET_TYPE = "motor"
TEST_METRIC = "temperature"
TEST_UNIT = "degC"


def _dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


@pytest.fixture(scope="session")
def db_conn():
    try:
        conn = psycopg2.connect(**_dsn())
    except Exception as e:
        pytest.skip(f"TimescaleDB 연결 불가: {e}")
    conn.autocommit = True
    yield conn
    conn.close()


@pytest.fixture(scope="session")
def client(db_conn):
    from api.main import app

    with TestClient(app) as c:
        yield c


def insert_readings(conn, rows: list[tuple]) -> None:
    """rows: (event_time, ingest_time, value) — asset/metric/unit/quality는 고정값."""
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO readings (event_time, ingest_time, asset_id, asset_type, metric, value, unit, quality)
            VALUES (%s, %s, %s, %s, %s, %s, %s, 'ok')
            ON CONFLICT (event_time, asset_id, metric) DO NOTHING
            """,
            [
                (et, it, TEST_ASSET_ID, TEST_ASSET_TYPE, TEST_METRIC, v, TEST_UNIT)
                for et, it, v in rows
            ],
        )


def delete_readings(conn, start: datetime, end: datetime) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM readings WHERE asset_id = %s AND metric = %s "
            "AND event_time >= %s AND event_time < %s",
            (TEST_ASSET_ID, TEST_METRIC, start, end),
        )


def utc(*args) -> datetime:
    return datetime(*args, tzinfo=timezone.utc)
