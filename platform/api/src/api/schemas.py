from datetime import datetime

from pydantic import BaseModel


class MetricOut(BaseModel):
    metric: str
    unit: str


class AssetOut(BaseModel):
    asset_id: str
    asset_type: str
    metrics: list[MetricOut]


class ReadingOut(BaseModel):
    event_time: datetime
    ingest_time: datetime
    value: float
    unit: str
    quality: str


class ReadingsPage(BaseModel):
    asset_id: str
    metric: str
    data: list[ReadingOut]
    next_cursor: str | None = None


class LatestReadingOut(BaseModel):
    asset_id: str
    metric: str
    unit: str
    value: float
    event_time: datetime
    ingest_time: datetime


class AggregateBucket(BaseModel):
    bucket_start: datetime
    avg_value: float
    min_value: float
    max_value: float
    count: int


class AggregateOut(BaseModel):
    asset_id: str
    metric: str
    bucket_seconds: int
    n_buckets: int
    data: list[AggregateBucket]
