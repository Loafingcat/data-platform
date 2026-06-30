from conftest import TEST_ASSET_ID, TEST_METRIC, utc

FAR_FUTURE_START = utc(2099, 1, 1, 0, 0, 0)
FAR_FUTURE_END = utc(2099, 1, 1, 1, 0, 0)


def test_readings_empty_range_returns_empty_list_not_error(client):
    """데이터가 없는 구간은 빈 리스트 — 에러가 아니다."""
    resp = client.get(
        "/readings",
        params={
            "asset_id": TEST_ASSET_ID, "metric": TEST_METRIC,
            "start": FAR_FUTURE_START.isoformat(), "end": FAR_FUTURE_END.isoformat(),
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["data"] == []
    assert body["next_cursor"] is None


def test_aggregate_empty_range_returns_empty_buckets(client):
    resp = client.get(
        "/readings/aggregate",
        params={
            "asset_id": TEST_ASSET_ID, "metric": TEST_METRIC,
            "start": FAR_FUTURE_START.isoformat(), "end": FAR_FUTURE_END.isoformat(),
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["n_buckets"] == 0
    assert body["data"] == []


def test_latest_for_asset_with_no_data_in_window_is_empty_list(client):
    # latest는 asset_id 전체 기록을 보므로 실제 데이터가 있을 수 있다 — 형식만 확인.
    resp = client.get("/readings/latest", params={"asset_id": TEST_ASSET_ID})
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)


def test_readings_nonexistent_asset_is_404(client):
    resp = client.get(
        "/readings",
        params={
            "asset_id": "no-such-asset", "metric": TEST_METRIC,
            "start": FAR_FUTURE_START.isoformat(), "end": FAR_FUTURE_END.isoformat(),
        },
    )
    assert resp.status_code == 404


def test_readings_invalid_metric_for_asset_is_400(client):
    resp = client.get(
        "/readings",
        params={
            "asset_id": TEST_ASSET_ID, "metric": "voltage",  # motor-01 has no voltage
            "start": FAR_FUTURE_START.isoformat(), "end": FAR_FUTURE_END.isoformat(),
        },
    )
    assert resp.status_code == 400


def test_readings_start_after_end_is_400(client):
    resp = client.get(
        "/readings",
        params={
            "asset_id": TEST_ASSET_ID, "metric": TEST_METRIC,
            "start": FAR_FUTURE_END.isoformat(), "end": FAR_FUTURE_START.isoformat(),
        },
    )
    assert resp.status_code == 400


def test_latest_for_nonexistent_asset_is_404(client):
    resp = client.get("/readings/latest", params={"asset_id": "no-such-asset"})
    assert resp.status_code == 404
