# collector

simulator(S1)가 노출하는 Modbus TCP 레지스터를 1초마다 polling해 Kafka로 적재하는 수집기.
입구에서 데이터 계약으로 스키마를 검증하고, 위반 레코드는 버리지 않고 dead-letter로 격리한다.

**구현 단계: S2 (완료)** — 언어는 Java 17 + Spring Boot (ADR-0005 참고: `../docs/decisions.md`).
가상 채용공고가 Python+Java를 함께 요구하고, ROADMAP이 이 단계를 Java의 자연스러운 자리로
지정했기 때문.

## 데이터 흐름

```
simulator (Modbus TCP, unit_id별 holding register)
        │  J2ModRegisterReader.readHoldingRegisters(unitId, count)
        ▼
ModbusPoller (@Scheduled, 1초)
        │  eventTime = 폴링 직전 시각, ingestTime = 검증 직후 시각 (둘 다 Instant.now(), UTC)
        ▼
ReadingValidator.validate(asset, metric, rawValue, eventTime, ingestTime)
   ├─ 통과 → Reading → Kafka "readings.raw" (key=assetId)
   └─ 위반 → DeadLetterRecord(원본 raw 값 보존 + 위반 사유) → Kafka "readings.dead-letter"
```

## 패키지 구조

- `contract/` — `ContractRegistry`가 `contracts/schema/{metrics,assets}.json`을 빌드 시점에
  복사된 클래스패스 리소스에서 읽어 `MetricSpec`/`Asset`으로 메모리에 올린다. Python의
  `contracts` 패키지와 **같은 JSON 원본**을 공유한다(ADR-0005) — 계약을 바꿀 때는 그 JSON
  하나만 고치면 양쪽 다 반영된다.
- `modbus/` — `RegisterReader` 인터페이스(j2mod 의존을 추상화) + 실제 구현 `J2ModRegisterReader`.
- `reading/` — `Reading`/`DeadLetterRecord` DTO, `ValidationResult`(sealed interface: Valid/Violation),
  `ReadingValidator`(디코딩 + 범위 검증).
- `pipeline/` — `ModbusPoller`: 스케줄링, 전체 폴링→검증→발행 루프, 성공/위반/폴링실패 카운터.
- `kafka/` — 토픽 이름 상수, `Instant`를 ISO-8601 UTC 문자열로 직렬화하는 Jackson 설정.

## 설계 포인트

- **eventTime vs ingestTime**: Modbus 프로토콜 자체엔 타임스탬프가 없다. `eventTime`은 폴링
  요청을 보내기 직전 시각(센서값 샘플링 시점에 가장 가까운 근사), `ingestTime`은 검증을 마치고
  Kafka로 보내기 직전 시각이다. 평소엔 밀리초 단위로만 다르지만, 폴링 지연이나 메시지 적체가
  생기면 이 간격이 벌어지는 걸 그대로 관측할 수 있다.
- **dead-letter는 스키마 위반 전용, 통신 실패와는 다르다**: Modbus 읽기 자체가 실패(장비
  unreachable 등)하면 `pollFailureCount`만 늘리고 다음 틱에서 재시도한다 — 이건 가용성 문제이지
  스키마 위반이 아니다. 반대로 레지스터는 읽혔지만 디코딩한 값이 계약 범위를 벗어나면(통신 중
  비트가 깨지는 등의 상황을 모사) dead-letter로 보낸다.
- **Kafka 발행 시 `acks=all`**: 절대 규칙 1(유실 방지) — 모든 in-sync replica의 ack을 받아야
  전송 성공으로 간주한다. (단일 브로커 구성이라 지금은 effectively acks=1과 동일하지만, 멀티
  브로커로 확장해도 설정을 바꿀 필요가 없도록 미리 맞춰둔다.)

## 실행

```bash
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --build collector
```

또는 로컬에서 (Kafka/시뮬레이터가 떠 있다는 가정):

```bash
cd collector
KAFKA_BOOTSTRAP_SERVERS=localhost:9094 MODBUS_HOST=localhost MODBUS_PORT=5020 ./gradlew bootRun
```

확인:

```bash
docker exec platform-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic readings.raw --max-messages 3
```

## 테스트

```bash
./gradlew test
```

- `ReadingValidatorTest` — (1) 정상 레지스터 값은 통과 (2) 디코딩하면 계약 범위를 벗어나는
  값(통신 오류로 깨진 레지스터를 모사)은 위반으로 거부 (3) 계약에 없는 metric도 거부.
- `ModbusPollerIntegrationTest` — 실제 Kafka 브로커(Testcontainers)에 대해 5개 Asset/15개
  레코드 중 1개를 일부러 깨뜨린 뒤, 14개는 `readings.raw`로, 1개는 `readings.dead-letter`로
  정확히 가는지 + `successCount`/`deadLetterCount` 카운터가 정확한지 끝까지 검증한다.
  **로컬 환경 노트**: 일부 Windows Docker Desktop 환경에서 Testcontainers(docker-java)가
  named pipe 호환성 문제로 Docker를 찾지 못해 이 테스트가 자동으로 **skip**된다(빌드는 깨지지
  않음 — `../docs/decisions.md` 운영 노트 참고). Linux CI에서는 정상 실행될 것으로 예상한다.
  같은 검증을 `docker compose up -d kafka`로 띄운 실제 브로커에 대해 수동으로 한 번 돌려
  (`ManualVerificationAgainstComposeKafkaTest`, 기본 `@Disabled`) 통과를 확인했다.
