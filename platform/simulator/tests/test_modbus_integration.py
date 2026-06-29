import socket
import threading
import time

from pymodbus.client import ModbusTcpClient
from pymodbus.server import ServerStop, StartTcpServer

from contracts import ASSETS, METRIC_REGISTRY
from simulator.modbus_server import RegisterUpdater, build_server_context


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_register_values_decode_back_to_contract_compliant_readings() -> None:
    """generator → encode → Modbus 레지스터 → (실제 TCP로) read → decode 전체 경로를 검증한다.

    이 테스트가 통과하면 "데이터 계약이 와이어 프로토콜을 통과해도 깨지지 않는다"가 증명된다.
    """
    context, slaves = build_server_context()
    updater = RegisterUpdater(slaves, interval=1000.0)  # 테스트 동안 자동 재갱신 방지
    updater.start()
    time.sleep(0.2)  # 최초 1틱이 반영될 시간

    port = _free_port()
    server_thread = threading.Thread(
        target=StartTcpServer,
        kwargs=dict(context=context, address=("127.0.0.1", port)),
        daemon=True,
    )
    server_thread.start()
    time.sleep(0.5)  # 서버 bind 대기

    client = ModbusTcpClient("127.0.0.1", port=port)
    try:
        assert client.connect()
        checked = 0
        for asset in ASSETS:
            metrics = asset.metrics
            response = client.read_holding_registers(0, count=len(metrics), slave=asset.unit_id)
            assert not response.isError()
            for offset, metric in enumerate(metrics):
                key = (asset.asset_id, metric)
                if key not in updater.last_readings:
                    continue  # 이번 틱에 결측으로 빠진 (asset, metric)
                spec = METRIC_REGISTRY[metric]
                decoded = spec.decode(response.registers[offset])
                expected = updater.last_readings[key].value
                assert abs(decoded - expected) <= spec.resolution / 2 + 1e-9
                checked += 1
        assert checked > 0
    finally:
        client.close()
        updater.stop()
        ServerStop()
