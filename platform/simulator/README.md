# simulator

다수 설비(Asset)의 시계열 데이터를 현실적으로 생성하는 센서 시뮬레이터.
Modbus TCP 서버로 동작하며, 설비 1대 = Modbus unit(slave) id 1개로 매핑한다.

**구현 단계: S1 (완료)** — 프로토콜은 Modbus TCP 단독 (ADR-0004 참고: `docs/decisions.md`).

## 구성

- 5개 Asset, 3개 Asset 종류, 15개 (asset, metric) 시계열 스트림 — `contracts.assets.ASSETS` 참고.
  - 전력계 ×2: 전압(V)·전류(A)·전력(kW)
  - 모터 ×2: rpm·온도(°C)·진동(mm/s)
  - 컨베이어 ×1: 속도(m/s)·부하(%)·온도(°C)
- 샘플링 주기: 1초(1Hz), 설비당 모든 Metric을 동시에 갱신.
- 노이즈/이상치/결측: `simulator.generator.ReadingGenerator` — 가우시안 노이즈 + 5분 주기
  완만한 드리프트, 이상치 0.5%, 결측 1%.

## 산업 데이터 특성 (절대 규칙 7과 직결)

- Modbus holding register는 16비트 **unsigned** 정수다. 계측값은 `contracts.metrics.MetricSpec`의
  `scale`(×1/×10/×100)로 정수 레지스터에 인코딩된다(`raw = round(value * scale)`).
  - 예: 전압 221.5V → ×10 → 레지스터 값 2215.
- `value_range`(데이터 계약)는 레지스터가 표현 가능한 폭(0~65535)을 넘지 않도록 설계 단계에서
  맞춰져 있다. temperature는 음수를 표현할 수 없어 하한을 0°C로 둔 것이 그 사례
  (실외 기온이 아닌 가동 설비 내부 온도라 현실적으로도 타당).
- 결측 틱에서는 레지스터를 갱신하지 않는다 → 직전 값이 그대로 남는 stale register가 되며,
  이는 실제 Modbus 장비가 응답을 멈췄을 때와 동일한 현상이다.
- Modbus 프로토콜 자체에는 타임스탬프가 없다. event_time은 **수집기가 폴링하는 순간**을
  채택하는 설계로 이어진다(S2). 폴링 주기(1초) 안에서 실제 발생 시각과의 오차는 1초 이하로 bounded.

## 실행

```bash
cd platform
uv run --no-editable python -m simulator.main   # MODBUS_PORT 기본 502
```

또는 전체 스택의 일부로:

```bash
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d simulator
```

호스트에서 폴링 확인(예시):

```python
from pymodbus.client import ModbusTcpClient
client = ModbusTcpClient("127.0.0.1", port=5020)  # SIMULATOR_MODBUS_PORT 기본값
client.connect()
client.read_holding_registers(0, count=3, slave=1).registers  # power-meter-01
```

## 테스트

```bash
cd platform
uv run --no-editable pytest -v
```

- `contracts/tests/test_metrics.py`: 인코딩/디코딩 왕복이 레지스터 분해능 안에서 정확한지.
- `contracts/tests/test_reading.py`: 데이터 계약(Reading) 검증 — 비-UTC 시각/미정의 metric/단위
  불일치/범위 초과를 모두 거부하는지.
- `simulator/tests/test_generator.py`: 20,000틱 생성 결과가 전부 계약을 만족하는지, 이상치·결측
  비율이 통계적으로 설정값(0.5%/1%) 근처인지.
- `simulator/tests/test_modbus_integration.py`: 실제 Modbus TCP 소켓으로 레지스터를 읽어 디코딩한
  값이 생성기가 만든 원본 값과 일치하는지(엔드투엔드 왕복).
