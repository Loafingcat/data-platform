import json
from dataclasses import dataclass
from enum import Enum
from importlib import resources


class AssetType(str, Enum):
    POWER_METER = "power_meter"
    MOTOR = "motor"
    CONVEYOR = "conveyor"


@dataclass(frozen=True)
class Asset:
    """설비 1대. unit_id는 Modbus TCP의 slave/unit identifier — 실제 현장에서
    PLC 1대가 가지는 주소에 대응한다. metrics는 이 설비가 내보내는 Metric의
    Modbus 레지스터 상 순서(offset)이기도 하다."""

    asset_id: str
    asset_type: AssetType
    unit_id: int
    metrics: tuple[str, ...]


def _load_assets() -> list[Asset]:
    """contracts/schema/assets.json이 유일한 원본이다 — Java 수집기(S2)도 빌드 시점에
    이 파일을 복사해 읽으므로, Asset 구성을 바꿀 때는 이 JSON 하나만 고치면 된다."""
    raw = json.loads(resources.files("contracts.schema").joinpath("assets.json").read_text())
    return [
        Asset(
            asset_id=item["asset_id"],
            asset_type=AssetType(item["asset_type"]),
            unit_id=item["unit_id"],
            metrics=tuple(item["metrics"]),
        )
        for item in raw
    ]


# S1 기본 시나리오: 전력계 2대, 모터 2대, 컨베이어 1대 (ADR-0004).
ASSETS: list[Asset] = _load_assets()
