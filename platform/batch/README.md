# batch

Polars/DuckDB 기반 배치 처리. 원천 시계열을 Parquet(Bronze)으로 떨어뜨리고
Silver/Gold로 정제·집계하는 메달리온 파이프라인.

**구현 단계: S5** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- 입력: Kafka 토픽 또는 TimescaleDB
- 출력: 시간 파티션된 Parquet (MinIO)
- 핵심 설계 포인트: 같은 구간 재처리 시 중복 없음(파티션 덮어쓰기 전략)
