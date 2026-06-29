from enum import Enum


class Unit(str, Enum):
    """계측값의 물리 단위. Reading.unit은 항상 이 값 중 하나여야 한다."""

    VOLT = "V"
    AMPERE = "A"
    KILOWATT = "kW"
    RPM = "rpm"
    CELSIUS = "degC"
    MM_PER_S = "mm/s"
    M_PER_S = "m/s"
    PERCENT = "%"
