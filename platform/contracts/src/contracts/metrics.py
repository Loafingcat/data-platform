from dataclasses import dataclass

from contracts.units import Unit

REGISTER_MAX = 65_535  # Modbus holding register는 16비트 unsigned (0~65535)


@dataclass(frozen=True)
class MetricSpec:
    """Metric 하나의 데이터 계약: 단위, Modbus 레지스터 인코딩 규칙, 유효 범위.

    raw = round(value * scale) 로 16비트 정수 레지스터에 담는다.
    scale이 클수록 소수점 분해능은 높아지지만 표현 가능한 물리값 상한은 낮아진다
    (절대 규칙 7: 정밀도와 표현 범위의 트레이드오프를 명시적으로 다룬다).
    """

    name: str
    unit: Unit
    scale: int
    value_range: tuple[float, float]

    @property
    def resolution(self) -> float:
        """레지스터 1 LSB가 표현하는 물리량 — 이 값보다 작은 변화는 표현 불가."""
        return 1.0 / self.scale

    def encode(self, value: float) -> int:
        if not (self.value_range[0] <= value <= self.value_range[1]):
            raise ValueError(
                f"{self.name}: value {value} out of valid range {self.value_range}"
            )
        raw = round(value * self.scale)
        if not (0 <= raw <= REGISTER_MAX):
            raise ValueError(
                f"{self.name}: encoded raw {raw} overflows 16-bit register"
            )
        return raw

    def decode(self, raw: int) -> float:
        return raw / self.scale


METRIC_REGISTRY: dict[str, MetricSpec] = {
    "voltage": MetricSpec("voltage", Unit.VOLT, scale=10, value_range=(180.0, 260.0)),
    "current": MetricSpec("current", Unit.AMPERE, scale=100, value_range=(0.0, 40.0)),
    "power": MetricSpec("power", Unit.KILOWATT, scale=100, value_range=(0.0, 15.0)),
    "rpm": MetricSpec("rpm", Unit.RPM, scale=1, value_range=(0.0, 3600.0)),
    # holding register는 16비트 unsigned(0~65535)라 음수를 표현할 수 없다. 실외 기온 센서가
    # 아니라 가동 중인 설비(모터/컨베이어) 내부 온도이므로 0°C 미만은 현실적으로 일어나지 않아
    # 계약 자체에서 하한을 0으로 둔다 — 이 제약이 곧 레지스터 폭(16비트)이 설계에 영향을 준 사례다.
    "temperature": MetricSpec(
        "temperature", Unit.CELSIUS, scale=10, value_range=(0.0, 120.0)
    ),
    "vibration": MetricSpec(
        "vibration", Unit.MM_PER_S, scale=100, value_range=(0.0, 25.0)
    ),
    "speed": MetricSpec("speed", Unit.M_PER_S, scale=100, value_range=(0.0, 5.0)),
    "load": MetricSpec("load", Unit.PERCENT, scale=10, value_range=(0.0, 100.0)),
}
