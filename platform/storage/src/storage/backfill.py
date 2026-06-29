"""S4: 수백만~수천만 건 규모의 과거 시계열을 TimescaleDB에 빠르게 백필한다.

실시간 경로(Kafka→Spark→upsert)를 거치지 않고 COPY로 직접 적재한다 — 대량 과거 데이터를
"실시간인 척" 흘려보내는 건 의미가 없고(S3에서 이미 그 경로의 정합성을 증명했다), 벌크 백필은
별도의 빠른 경로로 분리하는 게 실제 데이터 인프라에서도 흔한 패턴이다.

ingest_time은 event_time과 동일하게 둔다 — 이 데이터는 실제 수집 과정을 거치지 않았으므로
"수집 지연"이라는 개념 자체가 없고, 억지로 다른 값을 넣는 게 오히려 오해를 낳는다.

실행 전 readings 테이블을 TRUNCATE한다 — 벤치마크용 재현 가능한 데이터셋을 만들기 위함이고,
이 시점의 테이블에는 S1~S3에서 만든 스모크테스트 잔여 데이터만 있다고 가정한다.
"""

import io
import os
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import psycopg2

from contracts import ASSETS, METRIC_REGISTRY

# 시뮬레이터(S1)의 노이즈 모델과는 별개로 둔 단순화된 버전 — 벌크 생성 속도가 우선이라
# sine 드리프트 + 가우시안 노이즈만으로 "현실적인 척도"의 값을 만든다.
NOMINAL_RANGES: dict[str, tuple[float, float]] = {
    "voltage": (215.0, 225.0),
    "current": (10.0, 20.0),
    "power": (2.0, 4.0),
    "rpm": (1400.0, 1600.0),
    "temperature": (40.0, 70.0),
    "vibration": (1.0, 4.0),
    "speed": (0.8, 1.5),
    "load": (50.0, 80.0),
}

COPY_SQL = """
    COPY readings (event_time, ingest_time, asset_id, asset_type, metric, value, unit, quality)
    FROM STDIN WITH (FORMAT csv)
"""


def _dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


def _csv_batch(
    asset_id: str, asset_type: str, metric: str, unit: str,
    start: np.datetime64, offset_seconds: int, n: int, rng: np.random.Generator,
) -> io.StringIO:
    lo, hi = NOMINAL_RANGES[metric]
    mid, amp = (lo + hi) / 2, (hi - lo) / 2
    spec = METRIC_REGISTRY[metric]

    secs = np.arange(offset_seconds, offset_seconds + n)
    # 24시간 주기로 완만하게 흔들리는 부하 패턴 + 노이즈 (실시간 시뮬레이터의 단순화 버전)
    drift = amp * 0.5 * np.sin(2 * np.pi * secs / 86400.0)
    noise = rng.normal(0, amp * 0.05, size=n)
    values = np.clip(mid + drift + noise, spec.value_range[0], spec.value_range[1])

    times = start + secs.astype("timedelta64[s]")
    time_strs = times.astype("datetime64[us]").astype(str)

    buf = io.StringIO()
    lines = (
        f"{t}+00,{t}+00,{asset_id},{asset_type},{metric},{v:.4f},{unit},ok"
        for t, v in zip(time_strs, values)
    )
    buf.write("\n".join(lines))
    buf.seek(0)
    return buf


def run() -> None:
    days = int(os.environ.get("BACKFILL_DAYS", "30"))
    batch_rows = int(os.environ.get("BACKFILL_BATCH_ROWS", "500000"))
    total_seconds = days * 86400

    start_env = os.environ.get("BACKFILL_START")
    if start_env:
        start = np.datetime64(start_env)
    else:
        start_dt = datetime.now(timezone.utc) - timedelta(days=days)
        start = np.datetime64(start_dt.strftime("%Y-%m-%dT%H:%M:%S"))

    streams = [(asset, metric) for asset in ASSETS for metric in asset.metrics]
    expected_total = total_seconds * len(streams)
    print(
        f"[backfill] {days}일 x {len(streams)}개 스트림 = "
        f"예상 {expected_total:,}행 (시작: {start})",
        flush=True,
    )

    conn = psycopg2.connect(**_dsn())
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute("TRUNCATE readings")
        conn.commit()

        rng = np.random.default_rng(42)
        total_rows = 0
        t0 = time.time()
        for asset in ASSETS:
            for metric in asset.metrics:
                spec = METRIC_REGISTRY[metric]
                for offset in range(0, total_seconds, batch_rows):
                    n = min(batch_rows, total_seconds - offset)
                    buf = _csv_batch(
                        asset.asset_id, asset.asset_type.value, metric, spec.unit.value,
                        start, offset, n, rng,
                    )
                    with conn.cursor() as cur:
                        cur.copy_expert(COPY_SQL, buf)
                    conn.commit()
                    total_rows += n
                    elapsed = time.time() - t0
                    print(
                        f"[backfill] {asset.asset_id}/{metric}: "
                        f"{total_rows:,} / {expected_total:,} rows "
                        f"({total_rows / elapsed:,.0f} rows/s, {elapsed:.1f}s elapsed)",
                        flush=True,
                    )
        elapsed = time.time() - t0
        print(f"[backfill] 완료: {total_rows:,}행, {elapsed:.1f}초, "
              f"{total_rows / elapsed:,.0f} rows/s", flush=True)
    finally:
        conn.close()


if __name__ == "__main__":
    run()
