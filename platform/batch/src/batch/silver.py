"""S5 Silver: Bronze Parquet -> Silver Parquet (Polars 정제).

Bronze(원본 그대로)를 읽어 두 가지 파생 컬럼을 추가한다:
  - ingest_lag_s: 수집 지연(ingest_time - event_time, 초)
  - is_outlier:   IQR 1.5x 규칙으로 판별한 이상치 플래그 (스트림별 계산)

실시간 경로(Spark)가 보장하는 데이터는 "수집은 됐지만 이상치 여부를 모른다".
Silver 단계에서 배치로 이상치를 식별해 Gold/API 쪽에서 선택적으로 걸러낼 수 있게 한다.
같은 날짜 재실행 시 파일을 덮어쓴다 -- 멱등성 보장.

실행:
    cd platform
    uv run --no-editable python -m batch.silver
"""

import io
import sys
import time
from datetime import date

import polars as pl

from ._s3 import BUCKET, bronze_key, ensure_bucket, s3_client, silver_key


def _dates_from_bronze(s3) -> list[date]:
    """Bronze 레이어에 있는 파일 목록에서 날짜 목록을 뽑는다."""
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="bronze/")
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


def transform_day(s3, d: date) -> int:
    """하루치 Bronze를 읽어 Silver로 변환한다. 행 수를 반환."""
    try:
        obj = s3.get_object(Bucket=BUCKET, Key=bronze_key(d))
    except Exception:
        return 0

    df = pl.read_parquet(io.BytesIO(obj["Body"].read()))
    if df.is_empty():
        return 0

    # 수집 지연 (백필 데이터는 ingest_time == event_time 이라 0s 가 정상)
    df = df.with_columns(
        ((pl.col("ingest_time") - pl.col("event_time")).dt.total_seconds())
        .alias("ingest_lag_s")
    )

    # IQR 이상치 플래그: 스트림(asset_id, metric)별로 Q1/Q3 계산
    # 백필 데이터는 정규분포 노이즈라 대부분 정상 범위 — 극단값만 걸림
    stats = (
        df.group_by(["asset_id", "metric"])
        .agg(
            pl.col("value").quantile(0.25).alias("q1"),
            pl.col("value").quantile(0.75).alias("q3"),
        )
        .with_columns((pl.col("q3") - pl.col("q1")).alias("iqr"))
        .with_columns(
            (pl.col("q1") - 1.5 * pl.col("iqr")).alias("fence_lo"),
            (pl.col("q3") + 1.5 * pl.col("iqr")).alias("fence_hi"),
        )
    )

    df = (
        df.join(stats, on=["asset_id", "metric"], how="left")
        .with_columns(
            (
                (pl.col("value") < pl.col("fence_lo"))
                | (pl.col("value") > pl.col("fence_hi"))
            ).alias("is_outlier")
        )
        .drop(["q1", "q3", "iqr", "fence_lo", "fence_hi"])
    )

    buf = io.BytesIO()
    df.write_parquet(buf, compression="snappy")
    buf.seek(0)
    s3.put_object(Bucket=BUCKET, Key=silver_key(d), Body=buf.getvalue())
    return len(df)


def run() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    s3 = s3_client()
    ensure_bucket(s3)

    dates = _dates_from_bronze(s3)
    if not dates:
        print("[silver] Bronze 레이어가 비어 있음 -- bronze.py를 먼저 실행하세요.")
        return

    print(f"[silver] {dates[0]} ~ {dates[-1]} ({len(dates)}일) 정제 시작", flush=True)
    t0 = time.time()
    total_rows = 0
    for i, d in enumerate(dates, 1):
        n = transform_day(s3, d)
        total_rows += n
        elapsed = time.time() - t0
        print(
            f"[silver] {d} -> {silver_key(d)} ({n:,}행) "
            f"[{i}/{len(dates)}] {elapsed:.1f}s",
            flush=True,
        )

    print(
        f"[silver] 완료: {total_rows:,}행, {len(dates)}개 파일, "
        f"{time.time() - t0:.1f}s",
        flush=True,
    )


if __name__ == "__main__":
    run()
