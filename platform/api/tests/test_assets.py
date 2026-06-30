def test_list_assets_includes_known_asset(client):
    resp = client.get("/assets")
    assert resp.status_code == 200
    ids = {a["asset_id"] for a in resp.json()}
    assert "motor-01" in ids


def test_get_asset_returns_metrics(client):
    resp = client.get("/assets/motor-01")
    assert resp.status_code == 200
    body = resp.json()
    assert body["asset_type"] == "motor"
    metric_names = {m["metric"] for m in body["metrics"]}
    assert metric_names == {"rpm", "temperature", "vibration"}


def test_get_unknown_asset_is_404(client):
    resp = client.get("/assets/does-not-exist")
    assert resp.status_code == 404
