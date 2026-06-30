from datetime import timedelta

import pytest

from conftest import TEST_ASSET_ID, TEST_METRIC, delete_readings, insert_readings, utc

START = utc(2000, 1, 1, 0, 0, 0)
N_ROWS = 25


@pytest.fixture
def paginated_window(db_conn):
    rows = [(START + timedelta(seconds=i), START + timedelta(seconds=i, milliseconds=50), float(i)) for i in range(N_ROWS)]
    insert_readings(db_conn, rows)
    yield START, START + timedelta(seconds=N_ROWS)
    delete_readings(db_conn, START, START + timedelta(seconds=N_ROWS))


def test_pagination_walks_through_all_rows_without_overlap(client, paginated_window):
    start, end = paginated_window
    seen_values = []
    cursor = None
    pages = 0

    while True:
        params = {
            "asset_id": TEST_ASSET_ID,
            "metric": TEST_METRIC,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "limit": 10,
        }
        if cursor is not None:
            params["cursor"] = cursor
        resp = client.get("/readings", params=params)
        assert resp.status_code == 200
        body = resp.json()
        seen_values.extend(r["value"] for r in body["data"])
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            break
        assert pages < 10, "페이지네이션이 끝나지 않음 — 무한 루프 의심"

    assert pages == 3  # 25행, limit 10 -> 10+10+5
    assert seen_values == [float(i) for i in range(N_ROWS)]  # 순서 보존, 중복/누락 없음


def test_pagination_respects_limit(client, paginated_window):
    start, end = paginated_window
    resp = client.get(
        "/readings",
        params={
            "asset_id": TEST_ASSET_ID, "metric": TEST_METRIC,
            "start": start.isoformat(), "end": end.isoformat(), "limit": 5,
        },
    )
    body = resp.json()
    assert len(body["data"]) == 5
    assert body["next_cursor"] is not None
