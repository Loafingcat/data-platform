import logging
import threading
from datetime import datetime, timezone

from pymodbus.datastore import (
    ModbusSequentialDataBlock,
    ModbusServerContext,
    ModbusSlaveContext,
)

from contracts import ASSETS, METRIC_REGISTRY, Reading
from simulator.generator import ReadingGenerator

logger = logging.getLogger(__name__)

HOLDING_REGISTER_FC = 3  # pymodbus의 setValues/getValues가 받는 function code


def build_server_context() -> tuple[ModbusServerContext, dict[int, ModbusSlaveContext]]:
    """Asset 1대 = Modbus unit(slave) 1개. 각 unit의 holding register 블록은
    해당 Asset 종류가 내보내는 Metric 개수만큼, contracts.ASSET_METRIC_MAP 순서대로 잡는다."""
    slaves: dict[int, ModbusSlaveContext] = {}
    for asset in ASSETS:
        n = len(asset.metrics)
        block = ModbusSequentialDataBlock(0, [0] * n)
        slaves[asset.unit_id] = ModbusSlaveContext(hr=block, zero_mode=True)
    context = ModbusServerContext(slaves=slaves, single=False)
    return context, slaves


class RegisterUpdater(threading.Thread):
    """1초마다 모든 Asset의 레지스터를 새 값으로 갱신하는 백그라운드 스레드.

    결측(Reading=None)인 틱에서는 레지스터를 건드리지 않는다 — 직전 값이 그대로
    남아있는 "stale register"가 되며, 이는 실제 Modbus 장비가 응답을 멈췄을 때와
    동일한 현상이다. event_time은 Modbus 프로토콜 자체에 실려가지 않으므로(레지스터는
    값만 표현), 수집기(S2)가 폴링하는 순간을 event_time으로 채택하는 설계로 이어진다 —
    polling 주기(1초) 안에서는 실제 발생 시각과의 오차가 1초 이하로 bounded된다.
    """

    def __init__(
        self,
        slaves: dict[int, ModbusSlaveContext],
        *,
        interval: float = 1.0,
        generator: ReadingGenerator | None = None,
    ) -> None:
        super().__init__(daemon=True, name="register-updater")
        self._slaves = slaves
        self._interval = interval
        self._generator = generator or ReadingGenerator()
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self.last_readings: dict[tuple[str, str], Reading] = {}

    def stop(self) -> None:
        self._stop_event.set()

    def tick(self, *, now: datetime | None = None) -> None:
        """레지스터를 한 번 갱신한다. run()의 루프 본문이자, 테스트에서 직접 호출 가능."""
        moment = now or datetime.now(timezone.utc)
        for asset in ASSETS:
            slave = self._slaves[asset.unit_id]
            for offset, metric in enumerate(asset.metrics):
                reading = self._generator.next_reading(
                    asset.asset_id, asset.asset_type, metric, now=moment
                )
                if reading is None:
                    continue
                spec = METRIC_REGISTRY[metric]
                raw = spec.encode(reading.value)
                slave.setValues(HOLDING_REGISTER_FC, offset, [raw])
                with self._lock:
                    self.last_readings[(asset.asset_id, metric)] = reading

    def run(self) -> None:
        while not self._stop_event.is_set():
            self.tick()
            self._stop_event.wait(self._interval)
