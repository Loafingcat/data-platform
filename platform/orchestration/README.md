# orchestration

Apache Airflow 기반 배치 파이프라인 오케스트레이션.
S5 Bronze/Silver/Gold 파이프라인을 일별 스케줄로 관리한다.

**구현 단계: S6 (완료)** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

## 구조

```
orchestration/
  dags/
    lakehouse_pipeline.py  # 메인 DAG (Bronze >> Silver >> Gold)
  plugins/                 # Airflow 플러그인 (현재 비어 있음)
  Dockerfile               # apache/airflow + platform-batch 의존성
```

## DAG: `lakehouse_daily`

| 항목 | 값 |
|---|---|
| 스케줄 | 매일 00:30 UTC |
| start_date | 2026-06-23 (`LAKEHOUSE_DAG_START_DATE` 환경변수로 변경 가능) |
| catchup | True (과거 날짜 자동 백필) |
| max_active_runs | 4 (백필 시 4일치 병렬) |
| 재시도 | 최대 3회, 5분 간격 |

### 태스크 의존성

```
export_bronze >> transform_silver >> aggregate_gold
```

| 태스크 | 역할 | 멱등성 |
|---|---|---|
| `export_bronze` | TimescaleDB → Bronze Parquet (ds 날짜 하루치) | 동일 날짜 → 동일 S3 키 덮어쓰기 |
| `transform_silver` | Bronze → Silver (IQR 이상치 + 수집 지연) | 동일 Bronze → 동일 Silver 덮어쓰기 |
| `aggregate_gold` | Silver 전체 → Gold 일별 집계 (DuckDB) | 전체 재계산 → 항상 덮어쓰기 |

각 태스크는 처리 행 수·소요시간을 Airflow 로그에 기록하고 XCom으로 공유한다.

## 기동

```bash
# Airflow를 포함한 전체 스택 기동
cd platform
make up

# 또는 Airflow만 따로 기동 (timescaledb + minio가 먼저 healthy 상태여야 함)
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d \
  airflow-init airflow-webserver airflow-scheduler
```

최초 기동 시 `airflow-init` 컨테이너가:
1. TimescaleDB에 `airflow` 데이터베이스가 없으면 생성
2. `airflow db migrate` 실행 (스키마 초기화/업그레이드)
3. 관리자 계정 생성: `admin / admin`

`airflow-init`이 완료(service_completed_successfully)되면
`airflow-webserver`와 `airflow-scheduler`가 기동된다.

Airflow UI: http://localhost:8080 (admin / admin)

## 백필 확인

UI에서 `lakehouse_daily` DAG → Graph 뷰에서 각 태스크 상태를 확인하거나:

```bash
# 특정 날짜 수동 재실행 (멱등성 확인)
docker exec platform-airflow-scheduler \
  airflow dags test lakehouse_daily 2026-06-25

# 전체 DAG 백필 (start_date ~ today)
docker exec platform-airflow-scheduler \
  airflow dags backfill lakehouse_daily \
    --start-date 2026-06-23 --end-date 2026-06-30
```

## 멱등성 테스트

서비스가 기동 중일 때:

```bash
cd platform
TIMESCALEDB_HOST=localhost uv run --no-editable pytest batch/tests/test_idempotent.py -v
```

같은 날짜로 Bronze/Silver를 2번 실행해 내용이 동일한지(polars DataFrame 비교) 검증한다.
MinIO/TimescaleDB가 없으면 자동 스킵된다.

## Airflow 이미지 빌드

`orchestration/Dockerfile`은 `apache/airflow:2.10.4-python3.11`에
`platform-contracts` + `platform-batch` 의존성을 추가한다.

build context는 `platform/` 루트이고 `.dockerignore`가 `.venv/`, `__pycache__/`,
`tests/` 를 제외한다.

```bash
# 이미지만 따로 빌드해보고 싶을 때
cd platform
docker build -f orchestration/Dockerfile -t platform-airflow:latest .
```
