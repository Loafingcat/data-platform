from dataclasses import dataclass
from enum import Enum


class AssetType(str, Enum):
    POWER_METER = "power_meter"
    MOTOR = "motor"
    CONVEYOR = "conveyor"


# 각 Asset 종류가 내보내는 Metric과 Modbus 레지스터 상의 순서(offset).
# 실제 PLC처럼 "이 종류의 장비는 항상 이 순서로 레지스터를 채운다"는 고정 계약.
ASSET_METRIC_MAP: dict[AssetType, list[str]] = {
    AssetType.POWER_METER: ["voltage", "current", "power"],
    AssetType.MOTOR: ["rpm", "temperature", "vibration"],
    AssetType.CONVEYOR: ["speed", "load", "temperature"],
}


@dataclass(frozen=True)
class Asset:
    """설비 1대. unit_id는 Modbus TCP의 slave/unit identifier — 실제 현장에서
    PLC 1대가 가지는 주소에 대응한다."""

    asset_id: str
    asset_type: AssetType
    unit_id: int

    @property
    def metrics(self) -> list[str]:
        return ASSET_METRIC_MAP[self.asset_type]


# S1 기본 시나리오: 전력계 2대, 모터 2대, 컨베이어 1대 (ADR-0004).
ASSETS: list[Asset] = [
    Asset("power-meter-01", AssetType.POWER_METER, unit_id=1),
    Asset("power-meter-02", AssetType.POWER_METER, unit_id=2),
    Asset("motor-01", AssetType.MOTOR, unit_id=3),
    Asset("motor-02", AssetType.MOTOR, unit_id=4),
    Asset("conveyor-01", AssetType.CONVEYOR, unit_id=5),
]
