from datetime import timedelta

import pytest

from conftest import TEST_ASSET_ID, TEST_METRIC, delete_readings, insert_readings, utc

START = utc(2000, 1, 2, 0, 0, 0)


@pytest.fixture
def aggregate_window(db_conn):
    rows = [
        (START, START, 10.0),
        (START + timedelta(seconds=30), START + timedelta(seconds=30), 20.0),
        (START + timedelta(seconds=60), START + timedelta(seconds=60), 30.0),
        (START + timedelta(seconds=90), START + timedelta(seconds=90), 40.0),
    ]
    insert_readings(db_conn, rows)
    # max_points 하한이 10이라(API 설계), 120초 구간에선 항상 60초보다 촘촘한 버킷이
    # 선택된다. 같은 4개 점을 60초 버킷 2개로 묶이게 하려면 구간을 600초로 넓힌다 —
    # choose_bucket_seconds(600, 10) == 60 (30초는 20버킷이라 10개 초과).
    yield START, START + timedelta(seconds=600)
    delete_readings(db_conn, START, START + timedelta(seconds=600))


def test_aggregate_buckets_match_manual_computation(client, aggregate_window):
    start, end = aggregate_window
    resp = client.get(
        "/readings/aggregate",
        params={
            "asset_id": TEST_ASSET_ID, "metric": TEST_METRIC,
            "start": start.isoformat(), "end": end.isoformat(), "max_points": 10,
        },
    )
    assert resp.status_code == 200
    body = resp.json()

    assert body["bucket_seconds"] == 60
    assert body["n_buckets"] == 2

    b0, b1 = body["data"]
    assert b0["avg_value"] == pytest.approx(15.0)
    assert b0["min_value"] == pytest.approx(10.0)
    assert b0["max_value"] == pytest.approx(20.0)
    assert b0["count"] == 2

    assert b1["avg_value"] == pytest.approx(35.0)
    assert b1["min_value"] == pytest.approx(30.0)
    assert b1["max_value"] == pytest.approx(40.0)
    assert b1["count"] == 2


def test_aggregate_more_max_points_gives_finer_buckets(client, aggregate_window):
    start, end = aggregate_window
    resp = client.get(
        "/readings/aggregate",
        params={
            "asset_id": TEST_ASSET_ID, "metric": TEST_METRIC,
            "start": start.isoformat(), "end": end.isoformat(), "max_points": 1000,
        },
    )
    body = resp.json()
    assert body["bucket_seconds"] == 1
    assert body["n_buckets"] == 4  # 4개 점이 각자 자기 버킷
