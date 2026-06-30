"""TimescaleDB 연결 풀.

요청마다 새 커넥션을 맺지 않고 작은 스레드 풀을 재사용한다 — FastAPI는 기본적으로
스레드풀에서 동기 핸들러를 돌리므로(psycopg2가 비동기가 아니라서) 풀 크기를
uvicorn worker의 동시 요청 수보다 넉넉히 잡아둔다.
"""

import os
from contextlib import contextmanager

from psycopg2.pool import ThreadedConnectionPool

_pool: ThreadedConnectionPool | None = None


def _dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


def init_pool(minconn: int = 1, maxconn: int = 10) -> None:
    global _pool
    if _pool is None:
        _pool = ThreadedConnectionPool(minconn, maxconn, **_dsn())


def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.closeall()
        _pool = None


@contextmanager
def get_conn():
    if _pool is None:
        init_pool()
    conn = _pool.getconn()
    try:
        yield conn
    finally:
        _pool.putconn(conn)
