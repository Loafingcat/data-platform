# tests

모듈 간 통합 테스트. 가능한 곳은 Testcontainers로 실제 의존성(Kafka, TimescaleDB 등)을
기동해 검증한다.

각 ROADMAP 단계는 해당 단계의 절대 규칙(유실 0, 멱등성 등)을 증명하는 테스트를
이 디렉터리 또는 각 모듈 내부의 `tests/`에 추가하며 진행한다.
