# storage

TimescaleDB 스키마/마이그레이션, 벌크 백필 적재기, 쿼리 벤치마크, Parquet 레이아웃 규약,
MinIO 버킷/정책 정의.

**구현 단계: S3 (TimescaleDB, 완료), S4 (백필·벤치마크, 완료), S5 (Parquet/MinIO 레이아웃)**
(ROADMAP 참고: 루트 `CLAUDE.md` 6절)

## sql/

`sql/001_create_readings_hypertable.sql` — `readings` 하이퍼테이블 정의. timescaledb
컨테이너의 `docker-entrypoint-initdb.d`에 마운트되어 **최초(빈 데이터 볼륨) 기동 시에만**
자동 실행된다(공식 postgres 이미지의 표준 동작). 이미 볼륨이 있는 상태에서 스키마를 바꾼
파일을 다시 적용하려면 `docker compose down`(볼륨 유지) 대신 해당 볼륨을 직접
`docker volume rm`해서 깨끗하게 재기동해야 한다 — 이 디렉터리는 마이그레이션 "도구"가
아니라 초기 스키마 1개만 다루는 단순한 init 스크립트임을 의식하고 쓴다.

- **시간 파티셔닝:** 청크 1일 — 현재 부하 가정(1Hz × 15 (asset,metric) 스트림 ≈ 하루 130만 행)
  에서 청크 하나가 메모리에 편하게 들어가는 크기.
- **인덱싱:** 유니크 제약 `(event_time, asset_id, metric)`(파티션 기준 컬럼 포함 필수) +
  보조 인덱스 `(asset_id, metric, event_time DESC)` — 대표 쿼리(특정 설비 기간 집계,
  최근값 조회)가 항상 이 두 컬럼으로 필터링되기 때문.
- **압축 정책:** 7일 지난 청크부터 압축, `segmentby='asset_id, metric'`.

자세한 트레이드오프는 `../docs/decisions.md` ADR-0006 참고.

## backfill.py / benchmark.py (S4)

`storage.backfill` — 실시간 경로(Kafka/Spark)를 거치지 않고 `COPY`로 과거 데이터를 직접
벌크 적재한다. `BACKFILL_DAYS`(기본 30)만큼의 1Hz 시계열을 5 Asset × 15 스트림 전체에
생성한다. **실행 전 `readings` 테이블을 TRUNCATE한다** — 재현 가능한 벤치마크 데이터셋을
만드는 게 목적이라, 다른 용도로 쌓아둔 데이터가 있다면 먼저 백업할 것.

```bash
cd platform
TIMESCALEDB_HOST=localhost BACKFILL_DAYS=7 uv run --no-editable python -m storage.backfill
```

`storage.benchmark` — 대표 쿼리 3종(기간 집계, 다운샘플링, 최근값 조회)을 연속집계/인덱스
적용 전후로 측정해 콘솔에 표로 찍는다. 측정 결과와 해석은
`../docs/benchmarks/s4_query_performance.md`.

```bash
cd platform
TIMESCALEDB_HOST=localhost uv run --no-editable python -m storage.benchmark
```

**디스크 용량 메모:** 30일(~3,890만 건) 백필 도중 호스트 디스크 부족 + Docker Desktop
백엔드 장애를 겪었다(`../docs/decisions.md` ADR-0007). 큰 규모로 다시 실행하기 전에
`docker system df`로 여유 공간을 확인할 것 — 특히 WSL2 환경에서는 `.vhdx` 가상 디스크가
한 번 커지면 내부 정리만으로는 호스트 디스크가 자동으로 줄지 않는다.
