# storage

TimescaleDB 스키마/마이그레이션, Parquet 레이아웃 규약, MinIO 버킷/정책 정의.

**구현 단계: S3 (TimescaleDB), S5 (Parquet/MinIO 레이아웃)** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- 핵심 설계 포인트: 시간 파티셔닝, 인덱싱, 압축 정책을 처음부터 문서화
