# storage

TimescaleDB 스키마/마이그레이션, Parquet 레이아웃 규약, MinIO 버킷/정책 정의.

**구현 단계: S3 (TimescaleDB, 완료), S5 (Parquet/MinIO 레이아웃)** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

## sql/

`sql/001_create_readings_hypertable.sql` — `readings` 하이퍼테이블 정의. timescaledb
컨테이너의 `docker-entrypoint-initdb.d`에 마운트되어 **최초(빈 데이터 볼륨) 기동 시에만**
자동 실행된다(공식 postgres 이미지의 표준 동작). 이미 볼륨이 있는 상태에서 스키마를 바꾼
파일을 다시 적용하려면 `docker compose down`(볼륨 유지) 대신 해당 볼륨을 직접
`docker volume rm`해서 깨끗하게 재기동해야 한다 — 이 디렉터리는 마이그레이션 "도구"가
아니라 초기 스키마 1개만 다루는 단순한 init 스크립트임을 의식하고 쓴다.

- **시간 파티셔닝:** 청크 1일 — 현재 부하 가정(1Hz × 5 설비 × 9 metric ≈ 하루 390만 행)에서
  청크 하나가 메모리에 편하게 들어가는 크기.
- **인덱싱:** 유니크 제약 `(event_time, asset_id, metric)`(파티션 기준 컬럼 포함 필수) +
  보조 인덱스 `(asset_id, metric, event_time DESC)` — 대표 쿼리(특정 설비 기간 집계,
  최근값 조회)가 항상 이 두 컬럼으로 필터링되기 때문.
- **압축 정책:** 7일 지난 청크부터 압축, `segmentby='asset_id, metric'`.

자세한 트레이드오프는 `../docs/decisions.md` ADR-0006 참고.
