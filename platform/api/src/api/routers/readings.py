from datetime import datetime

from fastapi import APIRouter, Query

from api.db import get_conn
from api.downsample import choose_bucket_seconds
from api.queries import fetch_aggregate, fetch_latest, fetch_readings_page
from api.schemas import (
    AggregateBucket,
    AggregateOut,
    LatestReadingOut,
    ReadingOut,
    ReadingsPage,
)
from api.validation import get_asset_or_404, get_metric_or_400, validate_time_range

router = APIRouter(prefix="/readings", tags=["readings"])


@router.get("", response_model=ReadingsPage)
def get_readings(
    asset_id: str,
    metric: str,
    start: datetime,
    end: datetime,
    limit: int = Query(default=500, ge=1, le=5000),
    cursor: datetime | None = Query(default=None, description="이전 응답의 next_cursor"),
) -> ReadingsPage:
    """설비별/기간별 원본 계측 레코드 조회 (keyset 페이지네이션)."""
    asset = get_asset_or_404(asset_id)
    unit = get_metric_or_400(asset, metric)
    validate_time_range(start, end)

    with get_conn() as conn, conn.cursor() as cur:
        rows = fetch_readings_page(cur, asset_id, metric, start, end, limit, cursor)

    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = rows[-1][0].isoformat() if has_more and rows else None

    return ReadingsPage(
        asset_id=asset_id,
        metric=metric,
        data=[
            ReadingOut(event_time=r[0], ingest_time=r[1], value=r[2], unit=r[3], quality=r[4])
            for r in rows
        ],
        next_cursor=next_cursor,
    )


@router.get("/latest", response_model=list[LatestReadingOut])
def get_latest(asset_id: str, metric: str | None = None) -> list[LatestReadingOut]:
    """설비의 최신값. metric을 생략하면 그 설비의 모든 metric 최신값을 반환."""
    asset = get_asset_or_404(asset_id)
    if metric is not None:
        get_metric_or_400(asset, metric)

    with get_conn() as conn, conn.cursor() as cur:
        rows = fetch_latest(cur, asset_id, metric)

    return [
        LatestReadingOut(
            asset_id=asset_id, metric=r[0], value=r[1], unit=r[2],
            event_time=r[3], ingest_time=r[4],
        )
        for r in rows
    ]


@router.get("/aggregate", response_model=AggregateOut)
def get_aggregate(
    asset_id: str,
    metric: str,
    start: datetime,
    end: datetime,
    max_points: int = Query(default=500, ge=10, le=2000),
) -> AggregateOut:
    """기간 집계 + 자동 다운샘플링.

    구간이 길어질수록 버킷 폭을 자동으로 늘려 응답 포인트 수를 max_points
    이하로 유지한다 — 클라이언트가 버킷 크기를 직접 계산할 필요가 없다.
    """
    asset = get_asset_or_404(asset_id)
    get_metric_or_400(asset, metric)
    validate_time_range(start, end)

    range_seconds = (end - start).total_seconds()
    bucket_seconds = choose_bucket_seconds(range_seconds, max_points)

    with get_conn() as conn, conn.cursor() as cur:
        rows = fetch_aggregate(cur, asset_id, metric, start, end, bucket_seconds)

    data = [
        AggregateBucket(bucket_start=r[0], avg_value=r[1], min_value=r[2], max_value=r[3], count=r[4])
        for r in rows
    ]
    return AggregateOut(
        asset_id=asset_id, metric=metric, bucket_seconds=bucket_seconds,
        n_buckets=len(data), data=data,
    )
