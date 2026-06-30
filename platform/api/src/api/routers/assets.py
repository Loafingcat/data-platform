from fastapi import APIRouter

from contracts.assets import ASSETS
from contracts.metrics import METRIC_REGISTRY

from api.schemas import AssetOut, MetricOut
from api.validation import get_asset_or_404

router = APIRouter(prefix="/assets", tags=["assets"])


def _to_asset_out(asset) -> AssetOut:
    return AssetOut(
        asset_id=asset.asset_id,
        asset_type=asset.asset_type.value,
        metrics=[
            MetricOut(metric=m, unit=METRIC_REGISTRY[m].unit.value) for m in asset.metrics
        ],
    )


@router.get("", response_model=list[AssetOut])
def list_assets() -> list[AssetOut]:
    return [_to_asset_out(a) for a in ASSETS]


@router.get("/{asset_id}", response_model=AssetOut)
def get_asset(asset_id: str) -> AssetOut:
    asset = get_asset_or_404(asset_id)
    return _to_asset_out(asset)
