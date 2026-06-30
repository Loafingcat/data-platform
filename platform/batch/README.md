# batch

Polars/DuckDB 기반 배치 처리 — 메달리온 아키텍처(Bronze/Silver/Gold) Lakehouse 파이프라인.

**구현 단계: S5 (완료)** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

## 파이프라인 구조

```
TimescaleDB (readings)
    |
    | [bronze.py]  SELECT * 날짜별로 읽어 Parquet 변환
    v
MinIO: bronze/year=YYYY/month=MM/day=DD/readings.parquet      (원본 그대로)
    |
    | [silver.py]  Polars: 수집 지연 계산 + IQR 이상치 플래그
    v
MinIO: silver/year=YYYY/month=MM/day=DD/readings_clean.parquet (정제)
    |
    | [gold.py]    DuckDB httpfs: (asset,metric,day) 단위 집계
    v
MinIO: gold/daily_stats.parquet                                (분석용 집계)
    |
    | [compare.py] OLTP(TimescaleDB) vs OLAP(DuckDB/Parquet) 3개 쿼리 비교
    v
docs/benchmarks/s5_oltp_vs_olap.md
```

## 핵심 설계 원칙

- **Bronze 소스**: TimescaleDB에서 배치로 읽는다. 실시간 경로(Kafka→Spark→TSDB)와
  배치 경로(TSDB→Parquet)를 분리해 OLTP vs OLAP 서사를 명확히 한다.
- **파티셔닝**: 날짜 단위(`year=YYYY/month=MM/day=DD/`). 재처리 단위 = 하루,
  같은 날짜를 다시 실행하면 동일 S3 키에 덮어쓴다 — **멱등성 보장**.
- **Silver 정제**:
  - `ingest_lag_s`: 수집 지연(ingest_time - event_time, 초). 백필 데이터는 0s가 정상.
  - `is_outlier`: 스트림(asset_id, metric)별 IQR × 1.5 규칙으로 이상치 플래그.
- **Gold 집계**: DuckDB httpfs로 MinIO Silver 파일을 직접 읽어 (asset, metric, day) 단위
  통계(avg/min/max/std/n_outliers/avg_lag) 계산. 파일을 로컬에 내려받지 않아도 됨.
- **compare.py**: OLTP vs OLAP 트레이드오프를 실측으로 증명. 결과를
  `docs/benchmarks/s5_oltp_vs_olap.md`에 자동 저장.

## 실행 순서

```bash
# 전제: docker compose up (timescaledb + minio 기동) + backfill 완료
cd platform

# 1. Bronze: TimescaleDB -> MinIO Parquet (readings 테이블 전체 기간)
TIMESCALEDB_HOST=localhost uv run --no-editable python -m batch.bronze

# 2. Silver: Bronze -> Silver (Polars 정제)
uv run --no-editable python -m batch.silver

# 3. Gold: Silver -> Gold 집계 (DuckDB)
uv run --no-editable python -m batch.gold

# 4. Compare: OLTP vs OLAP 벤치마크
TIMESCALEDB_HOST=localhost uv run --no-editable python -m batch.compare
```

MinIO 기본값: `localhost:9000`, 사용자/비밀번호 `platform/platform123`, 버킷 `lakehouse`.
환경변수로 덮어쓸 수 있다: `MINIO_HOST`, `MINIO_PORT`, `MINIO_ROOT_USER`,
`MINIO_ROOT_PASSWORD`, `MINIO_BUCKET`.

## 테스트

```bash
cd platform
uv run --no-editable pytest batch/tests/ -v
```

- `test_keys.py`: 파티션 키 포맷 단위 테스트 (외부 의존성 없음).
  Bronze/Silver/Gold 키가 올바른 Hive 스타일 경로를 생성하는지 확인.

통합 테스트(실제 MinIO/TimescaleDB 접속)는 S6 Airflow DAG 테스트에서 커버한다.

## 의존성

- `polars`: Silver 정제 (IQR 이상치, lag 계산)
- `duckdb` + httpfs: Gold 집계(MinIO 직접 쿼리), compare 벤치마크
- `pyarrow`: Bronze Parquet 직렬화, Gold 결과 저장
- `boto3`: MinIO S3 API 클라이언트 (버킷 생성, put/get/list)
- `psycopg2-binary`: TimescaleDB 연결 (Bronze, compare)
