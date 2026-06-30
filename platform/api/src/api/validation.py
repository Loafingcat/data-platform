"""요청 파라미터를 데이터 계약(contracts 패키지)에 대해 검증한다.

asset_id/metric의 "정답"은 시뮬레이터·수집기·배치가 모두 같이 참조하는
contracts.assets / contracts.metrics 다 — API가 자체적으로 목록을 또 정의하면
드리프트가 생기므로 여기서도 같은 단일 소스를 그대로 쓴다.
"""

from fastapi import HTTPException

from contracts.assets import ASSETS, Asset
from contracts.metrics import METRIC_REGISTRY

_ASSETS_BY_ID: dict[str, Asset] = {a.asset_id: a for a in ASSETS}


def get_asset_or_404(asset_id: str) -> Asset:
    asset = _ASSETS_BY_ID.get(asset_id)
    if asset is None:
        raise HTTPException(status_code=404, detail=f"unknown asset_id '{asset_id}'")
    return asset


def get_metric_or_400(asset: Asset, metric: str) -> str:
    if metric not in asset.metrics:
        raise HTTPException(
            status_code=400,
            detail=f"asset '{asset.asset_id}' has no metric '{metric}' "
            f"(valid: {list(asset.metrics)})",
        )
    return METRIC_REGISTRY[metric].unit.value


def validate_time_range(start, end) -> None:
    if start >= end:
        raise HTTPException(status_code=400, detail="'start' must be before 'end'")
