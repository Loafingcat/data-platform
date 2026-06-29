# streaming

Kafka 프로듀서/컨슈머 및 실시간 처리 잡(Spark Structured Streaming 또는 Flink).
TimescaleDB로의 at-least-once + 업서트 적재를 담당.

**구현 단계: S3** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- 입력: Kafka 토픽
- 출력: TimescaleDB 하이퍼테이블
- 핵심 설계 포인트: 컨슈머 오프셋 커밋 시점, 중복 방지를 위한 업서트 키
