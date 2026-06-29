# collector

simulator로부터 데이터를 읽어 Kafka로 적재하는 수집기. 입구에서 스키마 검증을 수행하고,
위반 레코드는 dead-letter로 격리·카운트한다. event_time/ingest_time을 분리해 보존한다.

**구현 단계: S2** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- 언어 선택(Python vs Java/Spring)은 S2에서 먼저 제안하고 ADR로 기록한다 (`docs/decisions.md`).
- 입력: simulator (Modbus/MQTT)
- 출력: Kafka 토픽 + dead-letter 저장소
