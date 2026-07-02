# 데이터 플랫폼 프로젝트 온보딩 가이드

이 문서는 `Loafingcat/data-platform` 프로젝트를 이해하고, 기술 면접에서 설명할 수 있도록 정리한 독립형 온보딩 자료입니다.

목표는 단순히 "무엇을 만들었다"가 아니라, 아래 내용을 스스로 설명할 수 있게 만드는 것입니다.

- 전체 프로젝트 구조
- 데이터 흐름
- 주요 컴포넌트 역할
- 코드 위치
- 실행/배포/테스트 파일
- 학습 순서
- 면접에서 바로 말할 수 있는 설명

---

## 0. 프로젝트를 보는 큰 순서

이 프로젝트는 아래 순서로 보면 이해하기 쉽습니다.

1. 데이터 계약: 어떤 설비, 측정값, 단위를 다루는가
2. 시뮬레이터: 가짜 산업 설비 데이터를 어떻게 만드는가
3. 수집기: Modbus 데이터를 읽고 Kafka로 보내는가
4. 실시간 처리: Kafka 데이터를 TimescaleDB에 어떻게 적재하는가
5. 저장소 설계: TimescaleDB hypertable, upsert, index, compression
6. 배치 처리: TimescaleDB 데이터를 Lakehouse Parquet로 넘기는가
7. API: 데이터를 어떻게 조회하게 만드는가
8. 운영: Airflow, Prometheus, Grafana, Docker, Kubernetes
9. 검증: pytest, JUnit, Testcontainers, CI

---

## 1. 루트 디렉터리 구조

```text
data-platform/
├── README.md
├── CLAUDE.md
├── B_dataplatform__CLAUDE.md
├── Makefile
├── .github/
├── platform/
└── streamlit_demo/
```

### 주요 파일과 폴더

- `README.md`: 프로젝트 전체 소개, 실행 방법, 아키텍처 요약
- `CLAUDE.md`: 프로젝트 설계 원칙과 구현 규칙
- `Makefile`: `make up`, `make test`, `make down` 같은 실행 명령
- `.github/workflows/ci.yml`: GitHub Actions CI 설정
- `platform/`: 실제 데이터 플랫폼 본체
- `streamlit_demo/`: Streamlit Cloud용 포트폴리오 데모 화면

---

## 2. platform 하위 폴더 역할

```text
platform/
├── contracts/
├── simulator/
├── collector/
├── streaming/
├── storage/
├── batch/
├── orchestration/
├── api/
├── monitoring/
├── deploy/
├── docs/
└── tests/
```

### contracts

데이터 계약을 관리합니다.

여기서 정의하는 것은 다음과 같습니다.

- 설비 목록
- 설비 타입
- 측정 항목
- 단위
- 값 범위
- reading schema

중요 위치:

- `platform/contracts/src/contracts/schema/assets.json`
- `platform/contracts/src/contracts/schema/metrics.json`
- `platform/contracts/src/contracts/reading.py`
- `platform/contracts/src/contracts/assets.py`
- `platform/contracts/src/contracts/metrics.py`

이 폴더는 가장 먼저 봐야 합니다. 이 프로젝트의 모든 데이터 흐름은 "어떤 데이터가 정상인가"라는 계약에서 시작하기 때문입니다.

### simulator

Modbus TCP 기반 센서 시뮬레이터입니다.

실제 공장 설비가 없으므로, 산업 설비에서 나올 법한 센서 데이터를 생성하고 Modbus TCP 서버로 노출합니다.

중요 위치:

- `platform/simulator/src/simulator/main.py`
- `platform/simulator/src/simulator/modbus_server.py`
- `platform/simulator/src/simulator/generator.py`

### collector

Java/Spring Boot 기반 수집기입니다.

역할은 다음과 같습니다.

- Modbus TCP에서 센서값 polling
- 데이터 계약 검증
- 정상 데이터는 Kafka `readings.raw`로 발행
- 비정상 데이터는 dead-letter topic으로 분리
- Prometheus metric 노출

중요 위치:

- `platform/collector/src/main/java/com/platform/collector/CollectorApplication.java`
- `platform/collector/src/main/java/com/platform/collector/pipeline/ModbusPoller.java`
- `platform/collector/src/main/java/com/platform/collector/reading/ReadingValidator.java`
- `platform/collector/src/main/java/com/platform/collector/kafka/KafkaTopics.java`
- `platform/collector/src/main/resources/application.yml`

### streaming

Kafka 데이터를 TimescaleDB에 실시간 적재하는 Spark Structured Streaming 코드입니다.

핵심 설계는 다음과 같습니다.

- Kafka `readings.raw` consume
- Spark micro-batch 처리
- `foreachBatch`로 TimescaleDB에 write
- `(event_time, asset_id, metric)` 기준 upsert
- checkpoint 기반 재처리
- at-least-once 전달 + idempotent upsert 조합

중요 위치:

- `platform/streaming/src/streaming/kafka_to_timescaledb.py`

### storage

TimescaleDB 스키마와 backfill/benchmark 코드가 있습니다.

중요 위치:

- `platform/storage/sql/001_create_readings_hypertable.sql`
- `platform/storage/src/storage/backfill.py`
- `platform/storage/src/storage/benchmark.py`

### batch

Lakehouse 배치 처리 코드입니다.

TimescaleDB 데이터를 Parquet 기반 Bronze/Silver/Gold 구조로 변환합니다.

중요 위치:

- `platform/batch/src/batch/bronze.py`
- `platform/batch/src/batch/silver.py`
- `platform/batch/src/batch/gold.py`
- `platform/batch/src/batch/_s3.py`
- `platform/batch/src/batch/quality.py`
- `platform/batch/src/batch/quality_check.py`

### orchestration

Airflow DAG가 있습니다.

중요 위치:

- `platform/orchestration/dags/lakehouse_pipeline.py`
- `platform/orchestration/dags/data_quality_check.py`
- `platform/orchestration/airflow-init.sh`

### api

FastAPI 기반 조회 API입니다.

제공 기능은 다음과 같습니다.

- asset 목록 조회
- 최신 센서값 조회
- 기간별 원본 reading 조회
- keyset pagination
- aggregate/downsampling 조회

중요 위치:

- `platform/api/src/api/main.py`
- `platform/api/src/api/routers/assets.py`
- `platform/api/src/api/routers/readings.py`
- `platform/api/src/api/queries.py`
- `platform/api/src/api/schemas.py`
- `platform/api/src/api/downsample.py`
- `platform/api/src/api/db.py`

### monitoring

Prometheus/Grafana 설정입니다.

중요 위치:

- `platform/monitoring/prometheus/prometheus.yml`
- `platform/monitoring/grafana/dashboards/asset_timeseries.json`
- `platform/monitoring/grafana/dashboards/pipeline_metrics.json`
- `platform/monitoring/grafana/dashboards/data_quality.json`
- `platform/monitoring/grafana/provisioning/datasources/prometheus.yml`
- `platform/monitoring/grafana/provisioning/datasources/timescaledb.yml`

### deploy

로컬 및 Kubernetes 배포 설정입니다.

중요 위치:

- `platform/deploy/docker-compose.yml`
- `platform/deploy/.env.example`
- `platform/deploy/k8s/base/kustomization.yaml`

### docs

프로젝트 설명과 설계 결정 문서입니다.

중요 위치:

- `platform/docs/architecture.md`
- `platform/docs/decisions.md`
- `platform/docs/interview.md`
- `platform/docs/portfolio_brief.md`
- `platform/docs/benchmarks/s4_query_performance.md`
- `platform/docs/benchmarks/s5_oltp_vs_olap.md`

---

## 3. 전체 데이터 흐름

```text
Modbus TCP simulator
  -> Java/Spring Boot collector
  -> Kafka readings.raw
  -> Spark Structured Streaming
  -> TimescaleDB hypertable
  -> FastAPI / Grafana

TimescaleDB
  -> Airflow DAG
  -> Bronze Parquet
  -> Silver Parquet
  -> Gold aggregate Parquet
  -> MinIO Lakehouse
```

운영 계층은 다음처럼 붙습니다.

```text
collector / streaming / batch / quality check
  -> Prometheus / Pushgateway
  -> Grafana dashboard
```

---

## 4. 주요 실행 파일

### Simulator

- `platform/simulator/src/simulator/main.py`

이 파일은 Modbus TCP 서버를 실행합니다.

### Collector

- `platform/collector/src/main/java/com/platform/collector/CollectorApplication.java`
- `platform/collector/src/main/java/com/platform/collector/pipeline/ModbusPoller.java`

`ModbusPoller`가 실제 polling과 Kafka 발행의 핵심입니다.

### Streaming

- `platform/streaming/src/streaming/kafka_to_timescaledb.py`

Kafka consume, Spark streaming, TimescaleDB upsert가 들어 있습니다.

### Batch

- `platform/batch/src/batch/bronze.py`
- `platform/batch/src/batch/silver.py`
- `platform/batch/src/batch/gold.py`

Bronze, Silver, Gold Lakehouse 단계를 각각 담당합니다.

### API

- `platform/api/src/api/main.py`
- `platform/api/src/api/routers/readings.py`
- `platform/api/src/api/routers/assets.py`

FastAPI 앱과 라우터입니다.

### Streamlit Demo

- `streamlit_demo/streamlit_app.py`

포트폴리오와 데모 영상용 화면입니다.

---

## 5. 주요 설정 파일

### Python workspace

- `platform/pyproject.toml`

`uv` workspace 설정이 있습니다.

workspace member:

- `contracts`
- `simulator`
- `streaming`
- `storage`
- `batch`
- `api`

### Java collector

- `platform/collector/build.gradle`
- `platform/collector/settings.gradle`
- `platform/collector/src/main/resources/application.yml`

### Docker Compose

- `platform/deploy/docker-compose.yml`
- `platform/deploy/.env.example`

### TimescaleDB schema

- `platform/storage/sql/001_create_readings_hypertable.sql`

여기서 `readings` hypertable, unique key, index, compression policy를 정의합니다.

### Kubernetes/Kustomize

- `platform/deploy/k8s/base/kustomization.yaml`
- `platform/deploy/k8s/base/*.yaml`

### CI/CD

- `.github/workflows/ci.yml`

---

## 6. Docker Compose 구성

`platform/deploy/docker-compose.yml`에는 다음 서비스들이 정의되어 있습니다.

- `timescaledb`
- `kafka`
- `minio`
- `mongodb`
- `simulator`
- `collector`
- `streaming`
- `airflow-init`
- `airflow-webserver`
- `airflow-scheduler`
- `api`
- `grafana`
- `prometheus`
- `pushgateway`

루트 `Makefile` 명령:

```bash
make up
make ps
make health
make test
make test-collector
make down
```

---

## 7. Kubernetes/Kustomize 구성

Kubernetes 배포 파일 위치:

```text
platform/deploy/k8s/base/
```

중요 파일:

- `namespace.yaml`
- `configmap.yaml`
- `secret.yaml`
- `timescaledb.yaml`
- `kafka.yaml`
- `mongodb.yaml`
- `minio.yaml`
- `simulator.yaml`
- `collector.yaml`
- `streaming.yaml`
- `api.yaml`
- `airflow.yaml`
- `grafana.yaml`
- `prometheus.yaml`
- `pushgateway.yaml`
- `kustomization.yaml`

면접에서 말할 포인트:

Docker Compose는 로컬 통합 실행용이고, Kubernetes manifest는 컨테이너를 운영 환경에 배포하기 위한 구조입니다.

---

## 8. 테스트 코드 위치

### Python tests

- `platform/contracts/tests`
- `platform/simulator/tests`
- `platform/streaming/tests`
- `platform/batch/tests`
- `platform/api/tests`

### Java tests

- `platform/collector/src/test/java`

중요 테스트:

- `ReadingValidatorTest.java`
- `ModbusPollerIntegrationTest.java`
- `test_recovery.py`
- `test_partition_assignment.py`
- `test_readings_pagination.py`
- `test_readings_aggregate.py`
- `test_idempotent.py`
- `test_quality.py`

---

## 9. CI/CD

CI 파일:

```text
.github/workflows/ci.yml
```

구성:

- Python pytest job
- Java collector JUnit5/Testcontainers job
- TimescaleDB/Kafka를 띄운 상태에서 일부 테스트 실행
- Java collector는 Gradle test 실행

면접에서 말할 포인트:

단순 단위 테스트만 둔 것이 아니라, Kafka와 TimescaleDB 같은 외부 의존성을 실제로 띄우는 통합 테스트도 포함했습니다.

---

## 10. 학습 로드맵

### 1일차: 전체 그림

읽을 파일:

- `README.md`
- `platform/docs/architecture.md`
- `platform/deploy/docker-compose.yml`

목표:

- 전체 데이터 흐름을 말할 수 있어야 합니다.
- 각 컴포넌트가 왜 있는지 설명할 수 있어야 합니다.

### 2일차: 데이터 계약

읽을 파일:

- `platform/contracts/src/contracts/schema/assets.json`
- `platform/contracts/src/contracts/schema/metrics.json`
- `platform/contracts/src/contracts/reading.py`
- `platform/collector/src/main/java/com/platform/collector/reading/ReadingValidator.java`

목표:

- 정상 데이터와 비정상 데이터를 구분하는 기준을 설명할 수 있어야 합니다.

### 3일차: 수집 경로

읽을 파일:

- `platform/simulator/src/simulator/main.py`
- `platform/simulator/src/simulator/modbus_server.py`
- `platform/collector/src/main/java/com/platform/collector/pipeline/ModbusPoller.java`
- `platform/collector/src/main/java/com/platform/collector/kafka/KafkaTopics.java`

목표:

- Modbus polling에서 Kafka publish까지 설명할 수 있어야 합니다.

### 4일차: 실시간 적재

읽을 파일:

- `platform/streaming/src/streaming/kafka_to_timescaledb.py`
- `platform/storage/sql/001_create_readings_hypertable.sql`

목표:

- checkpoint, micro-batch, upsert, unique key를 연결해서 설명할 수 있어야 합니다.

### 5일차: 조회 API

읽을 파일:

- `platform/api/src/api/main.py`
- `platform/api/src/api/routers/readings.py`
- `platform/api/src/api/queries.py`
- `platform/api/src/api/downsample.py`

목표:

- latest 조회, 기간 조회, keyset pagination, aggregate/downsampling을 설명할 수 있어야 합니다.

### 6일차: Lakehouse/Airflow

읽을 파일:

- `platform/batch/src/batch/bronze.py`
- `platform/batch/src/batch/silver.py`
- `platform/batch/src/batch/gold.py`
- `platform/orchestration/dags/lakehouse_pipeline.py`
- `platform/orchestration/dags/data_quality_check.py`

목표:

- Bronze/Silver/Gold 구조와 Airflow DAG의 역할을 설명할 수 있어야 합니다.

### 7일차: 운영/배포/테스트

읽을 파일:

- `platform/monitoring/prometheus/prometheus.yml`
- `platform/monitoring/grafana/dashboards/*.json`
- `platform/deploy/k8s/base/*.yaml`
- `.github/workflows/ci.yml`
- 테스트 코드 전체

목표:

- 운영에서 어떤 지표를 보고, 장애가 났을 때 어디를 확인할지 설명할 수 있어야 합니다.

---

## 11. 면접에서 바로 말할 수 있는 30초 설명

이 프로젝트는 산업 설비에서 발생하는 시계열 센서 데이터를 안정적으로 수집하고 조회하기 위한 end-to-end 데이터 플랫폼입니다. Modbus TCP 시뮬레이터가 센서값을 만들고, Java/Spring collector가 데이터를 검증한 뒤 Kafka로 보냅니다. Spark Structured Streaming이 Kafka 데이터를 TimescaleDB hypertable에 upsert 방식으로 적재하고, 배치 경로에서는 TimescaleDB 데이터를 Parquet 기반 Bronze/Silver/Gold Lakehouse로 변환합니다. FastAPI로 최신값과 기간 조회, 집계 API를 제공하고, Airflow, Prometheus, Grafana, Docker Compose, Kubernetes 구성을 통해 운영 관점까지 다뤘습니다.

---

## 12. 비전공자에게 설명하는 버전

공장 설비에서 계속 숫자 데이터가 나온다고 생각하면 됩니다. 예를 들면 모터의 온도, 진동, 회전수 같은 값입니다. 이 프로젝트는 그런 데이터를 안정적으로 모으고, 이상한 데이터는 따로 분리하고, 실시간으로 조회하고, 나중에 분석할 수 있게 저장하는 전체 흐름을 구현한 것입니다.

---

## 13. 채용 담당자에게 설명하는 버전

산업 시계열 데이터를 대상으로 수집, 메시징, 실시간 적재, 배치 Lakehouse, API, 모니터링, 배포까지 end-to-end로 구현한 데이터 플랫폼 프로젝트입니다. 단순 CRUD가 아니라 데이터 정합성, 장애 복구, 멱등 적재, 운영 지표, CI까지 고려해 데이터 엔지니어링 실무 흐름을 포트폴리오로 재현했습니다.

---

## 14. 기술 면접관에게 설명하는 버전

수집 계층은 Java/Spring Boot collector가 Modbus TCP simulator를 polling하고, 데이터 계약 검증 후 Kafka `readings.raw` topic으로 발행합니다. 실시간 적재 계층은 Spark Structured Streaming이 Kafka를 consume하고 `foreachBatch`에서 TimescaleDB에 upsert합니다. TimescaleDB는 `(event_time, asset_id, metric)` unique key와 hypertable 구조를 사용해 재처리 시 중복 적재를 막습니다. 배치 계층은 TimescaleDB에서 Bronze Parquet를 만들고, Polars로 Silver 정제, DuckDB httpfs로 Gold 집계를 생성합니다. Airflow가 배치를 스케줄링하고, Prometheus/Grafana가 collector, streaming, batch, data quality metric을 관찰합니다.

---

## 15. 지금 단계 확인 질문

1. 이 프로젝트에서 `contracts` 폴더가 왜 가장 먼저 봐야 할 부분인가?
2. `collector`가 Python이 아니라 Java/Spring Boot로 되어 있는 이유를 어떻게 설명할 수 있는가?
3. Kafka가 없다면 simulator에서 TimescaleDB로 직접 저장하는 구조에서 어떤 문제가 생길 수 있는가?
4. TimescaleDB와 Lakehouse를 둘 다 둔 이유는 무엇인가?
5. 면접관이 "이 프로젝트에서 장애 복구는 어디에 구현되어 있나요?"라고 물으면 어떤 파일부터 가리켜야 하는가?

---

## 16. 다음 단계 예고

다음 단계에서는 `1단계. 프로젝트 전체 그림 이해`를 더 깊게 다룹니다.

다룰 내용:

- 이 프로젝트가 해결하려는 문제
- 산업 시계열 데이터가 무엇인지
- 일반 서비스 데이터와 어떻게 다른지
- 전체 데이터 흐름
- 각 컴포넌트 역할
- 쉬운 설명
- 기술 설명
- 실제 코드 위치
- 30초 답변
- 확인 질문

---

# 확장 학습판

아래 내용은 기술 면접 준비용 확장 버전입니다. 목표는 README를 외우는 것이 아니라, 면접관이 어느 파일을 물어봐도 "왜 그렇게 설계했는지"까지 말할 수 있게 되는 것입니다.

---

## 17. 1단계: 프로젝트 전체 그림 이해

### 쉬운 설명

이 프로젝트는 공장 설비에서 계속 발생하는 센서 데이터를 안정적으로 모으고, 실시간으로 조회하고, 나중에 분석할 수 있게 저장하는 시스템입니다. 예를 들어 모터의 온도, 진동, 회전수 같은 값이 계속 들어오면, 이 값이 정상 범위인지 확인하고, Kafka를 거쳐 TimescaleDB에 저장합니다. 이후 FastAPI와 Grafana로 조회하고, Airflow 배치로 Parquet Lakehouse도 만듭니다.

### 기술 설명

수집 경로는 `simulator -> collector -> Kafka -> Spark Structured Streaming -> TimescaleDB`입니다. 배치 경로는 `TimescaleDB -> Bronze Parquet -> Silver Parquet -> Gold aggregate`입니다. 운영 계층은 Airflow, Prometheus, Grafana, Docker Compose, Kubernetes manifest로 구성됩니다. 핵심 설계 포인트는 데이터 계약 검증, dead-letter 분리, checkpoint 기반 재처리, TimescaleDB upsert 기반 멱등성, Lakehouse 배치의 파티션 덮어쓰기입니다.

### 실제 코드 위치

- 데이터 계약: `platform/contracts/src/contracts/schema/*.json`
- 수집기: `platform/collector/src/main/java/com/platform/collector/pipeline/ModbusPoller.java`
- Kafka topic: `platform/collector/src/main/java/com/platform/collector/kafka/KafkaTopics.java`
- 스트리밍: `platform/streaming/src/streaming/kafka_to_timescaledb.py`
- DB 스키마: `platform/storage/sql/001_create_readings_hypertable.sql`
- 배치: `platform/batch/src/batch/bronze.py`, `silver.py`, `gold.py`
- API: `platform/api/src/api/routers/readings.py`
- Airflow: `platform/orchestration/dags/*.py`
- 모니터링: `platform/monitoring`
- 배포: `platform/deploy`

### 30초 설명

이 프로젝트는 산업 설비에서 발생하는 시계열 센서 데이터를 수집, 검증, 실시간 적재, 배치 분석, API 조회, 모니터링까지 end-to-end로 구현한 데이터 플랫폼입니다. Modbus TCP 시뮬레이터가 센서값을 만들고, Java/Spring collector가 계약 검증 후 Kafka로 보냅니다. Spark Structured Streaming이 Kafka 데이터를 TimescaleDB에 upsert하고, Airflow 배치가 Parquet 기반 Bronze/Silver/Gold Lakehouse를 만듭니다. 운영 관점에서는 Prometheus/Grafana와 Docker/Kubernetes 구성을 포함했습니다.

### 확인 질문

1. 이 프로젝트에서 실시간 경로와 배치 경로는 각각 무엇인가?
2. TimescaleDB와 Lakehouse를 둘 다 둔 이유는 무엇인가?
3. Kafka는 어떤 완충 역할을 하는가?
4. 데이터 계약은 어느 단계에서 쓰이는가?
5. 이 프로젝트를 "단순 API 프로젝트"가 아니라 "데이터 플랫폼"이라고 부를 수 있는 이유는 무엇인가?

---

## 18. 2단계: 아키텍처 흐름 분석

### 18.1 Modbus TCP simulator

- 입력: 없음. 내부 generator가 설비별 센서값을 생성합니다.
- 처리: asset/metric별 값을 Modbus register 형태로 노출합니다.
- 출력: collector가 polling할 수 있는 Modbus TCP endpoint.
- 실패 시 문제: collector가 poll 실패 metric을 올리고 다음 polling 주기에 재시도합니다.
- 코드 위치: `platform/simulator/src/simulator/main.py`, `modbus_server.py`, `generator.py`
- 없으면 생기는 문제: 실제 설비 없이 end-to-end 데모와 테스트가 어렵습니다.

### 18.2 Java/Spring Boot collector

- 입력: Modbus TCP register 값.
- 처리: register 값을 metric 단위 값으로 decode하고 계약 범위 검증.
- 출력: 정상 데이터는 `readings.raw`, 비정상 데이터는 `readings.dead-letter`.
- 실패 시 문제: Kafka 발행 실패, Modbus 연결 실패, schema violation이 발생할 수 있습니다.
- 코드 위치: `ModbusPoller.java`, `ReadingValidator.java`, `KafkaTopics.java`
- 없으면 생기는 문제: 센서 데이터가 Kafka로 들어오지 않아 전체 파이프라인이 멈춥니다.

### 18.3 Kafka topics

- topic 이름: `readings.raw`, `readings.dead-letter`
- producer: Java collector
- consumer: Spark streaming
- key: `asset_id`
- value: JSON reading payload
- 실패 시 문제: broker 장애 시 producer/consumer가 일시적으로 처리하지 못합니다. 단, Kafka가 중간 버퍼라 downstream 장애와 수집을 분리할 수 있습니다.
- 코드 위치: `KafkaTopics.java`, `ModbusPoller.publish`

### 18.4 Spark Structured Streaming

- 입력: Kafka `readings.raw`
- 처리: JSON parsing, micro-batch, partition 처리, TimescaleDB upsert
- 출력: TimescaleDB `readings` table
- 실패 시 문제: checkpoint가 갱신되기 전 실패하면 같은 batch를 재처리할 수 있습니다.
- 대응: `(event_time, asset_id, metric)` unique key + upsert로 중복 결과를 막습니다.
- 코드 위치: `platform/streaming/src/streaming/kafka_to_timescaledb.py`

### 18.5 TimescaleDB hypertable

- 입력: streaming job이 insert/upsert한 readings
- 처리: hypertable chunking, index, compression
- 출력: FastAPI/Grafana/Batch가 조회하는 원천 시계열 저장소
- 실패 시 문제: API 조회 실패, streaming write 실패, batch export 실패
- 코드 위치: `platform/storage/sql/001_create_readings_hypertable.sql`

### 18.6 Batch Lakehouse

- 입력: TimescaleDB readings
- 처리: Bronze 원본 Parquet export, Silver 정제/품질 flag, Gold 일 단위 집계
- 출력: MinIO의 Parquet 파일
- 실패 시 문제: 장기 분석/집계 결과 갱신 실패
- 코드 위치: `batch/bronze.py`, `silver.py`, `gold.py`, `_s3.py`

### 18.7 FastAPI API

- 입력: HTTP request
- 처리: asset/metric 검증, 기간 검증, SQL query 실행
- 출력: JSON response
- 실패 시 문제: Grafana나 사용자가 최신값/기간 데이터를 볼 수 없습니다.
- 코드 위치: `platform/api/src/api`

### 18.8 Grafana/Prometheus/Pushgateway

- 입력: collector/streaming metric, batch/data-quality push metric
- 처리: Prometheus scrape, Pushgateway metric 수집, Grafana dashboard 시각화
- 출력: 운영 dashboard
- 실패 시 문제: 서비스는 돌 수 있지만 장애 감지가 늦어집니다.
- 코드 위치: `platform/monitoring`

### 18.9 Airflow scheduling

- 입력: 스케줄과 DAG 정의
- 처리: lakehouse daily batch, 10분 주기 data quality check
- 출력: MinIO Parquet 갱신, quality metric push
- 실패 시 문제: 배치 데이터가 최신화되지 않거나 품질 이상을 감지하지 못합니다.
- 코드 위치: `platform/orchestration/dags`

### 18.10 Docker/Kubernetes deployment

- Docker Compose: 로컬 통합 실행
- Kubernetes/Kustomize: k8s 배포 manifest
- 코드 위치: `platform/deploy/docker-compose.yml`, `platform/deploy/k8s/base`

---

## 19. 핵심 용어 사전

### 산업 시계열 데이터

- 정의: 설비에서 시간 순서대로 계속 발생하는 센서 데이터입니다.
- 프로젝트 위치: `readings` table의 `event_time`, `asset_id`, `metric`, `value`
- 중요한 이유: 순서, 지연, 중복, 결측을 고려해야 합니다.
- 면접 답변: "일반 CRUD 데이터와 달리 시간 축이 핵심이고, 최신값 조회와 기간 집계가 중요합니다."
- 헷갈리기 쉬운 점: 그냥 로그 데이터와 같다고 말하면 부족합니다. 설비/metric/unit 계약과 시간 기반 조회가 핵심입니다.
- 코드 경로: `platform/storage/sql/001_create_readings_hypertable.sql`

### Modbus TCP

- 정의: 산업 설비/PLC에서 자주 쓰이는 통신 프로토콜입니다.
- 프로젝트 위치: simulator와 collector 사이
- 중요한 이유: 실제 산업 데이터 수집 맥락을 재현합니다.
- 면접 답변: "실제 설비 대신 Modbus TCP simulator를 만들어 collector가 polling하도록 구성했습니다."
- 코드 경로: `platform/simulator`, `platform/collector/src/main/java/.../modbus`

### simulator

- 정의: 실제 설비 대신 센서값을 만들어주는 모듈입니다.
- 프로젝트 위치: `platform/simulator`
- 중요한 이유: 포트폴리오 환경에서도 end-to-end 파이프라인을 재현할 수 있습니다.
- 면접 답변: "실제 장비 없이도 수집부터 조회까지 검증하기 위해 만들었습니다."
- 코드 경로: `platform/simulator/src/simulator/main.py`

### collector

- 정의: 외부 데이터 소스에서 값을 읽어 메시징 시스템으로 보내는 수집기입니다.
- 프로젝트 위치: `platform/collector`
- 중요한 이유: 데이터가 시스템에 들어오는 입구라 검증과 dead-letter가 중요합니다.
- 면접 답변: "Modbus 값을 읽고 계약 검증 후 Kafka로 발행하는 Java/Spring Boot 서비스입니다."
- 코드 경로: `ModbusPoller.java`

### polling

- 정의: 일정 주기로 외부 시스템에 데이터를 요청하는 방식입니다.
- 프로젝트 위치: `@Scheduled` 기반 collector polling
- 중요한 이유: Modbus는 push가 아니라 collector가 주기적으로 읽는 구조입니다.
- 코드 경로: `ModbusPoller.poll`

### Kafka

- 정의: 분산 메시징/이벤트 스트리밍 플랫폼입니다.
- 프로젝트 위치: collector와 streaming 사이
- 중요한 이유: 수집과 적재를 분리하고, downstream 장애 시 버퍼 역할을 합니다.
- 면접 답변: "DB에 바로 쓰지 않고 Kafka를 둬서 생산자와 소비자를 분리했습니다."
- 코드 경로: `docker-compose.yml`, `KafkaTopics.java`

### topic

- 정의: Kafka에서 메시지가 저장되는 논리적 채널입니다.
- 프로젝트 위치: `readings.raw`, `readings.dead-letter`
- 중요한 이유: 정상 데이터와 비정상 데이터를 분리합니다.
- 코드 경로: `KafkaTopics.java`

### producer

- 정의: Kafka에 메시지를 쓰는 쪽입니다.
- 프로젝트 위치: collector
- 코드 경로: `ModbusPoller.publish`

### consumer

- 정의: Kafka에서 메시지를 읽는 쪽입니다.
- 프로젝트 위치: Spark Structured Streaming
- 코드 경로: `kafka_to_timescaledb.py`

### dead-letter topic

- 정의: 처리할 수 없거나 계약을 위반한 메시지를 격리하는 topic입니다.
- 프로젝트 위치: `readings.dead-letter`
- 중요한 이유: 이상 데이터를 조용히 버리지 않고 추적 가능합니다.
- 코드 경로: `ReadingValidator.java`, `ModbusPoller.java`

### Spark Structured Streaming

- 정의: Spark의 streaming 처리 API입니다.
- 프로젝트 위치: Kafka -> TimescaleDB
- 중요한 이유: Kafka stream을 micro-batch로 안정적으로 처리합니다.
- 코드 경로: `kafka_to_timescaledb.py`

### checkpoint

- 정의: streaming 처리 위치와 상태를 저장하는 메커니즘입니다.
- 프로젝트 위치: `CHECKPOINT_LOCATION`
- 중요한 이유: 실패 후 어디서부터 재처리할지 결정합니다.
- 코드 경로: `build_query`의 `checkpointLocation`

### micro-batch

- 정의: streaming 데이터를 작은 batch 단위로 처리하는 방식입니다.
- 프로젝트 위치: Spark `foreachBatch`
- 중요한 이유: DB write를 batch 단위로 묶고, 실패 시 batch 단위 재처리가 가능합니다.
- 코드 경로: `make_foreach_batch`

### TimescaleDB

- 정의: PostgreSQL 기반 시계열 DB 확장입니다.
- 프로젝트 위치: 실시간 원천 저장소
- 중요한 이유: 시간 기반 데이터 조회/집계/압축에 적합합니다.
- 코드 경로: `001_create_readings_hypertable.sql`

### hypertable

- 정의: TimescaleDB가 시간 기준으로 자동 partitioning하는 테이블입니다.
- 프로젝트 위치: `readings`
- 중요한 이유: 대량 시계열 데이터 저장과 조회에 적합합니다.
- 코드 경로: `create_hypertable('readings', 'event_time')`

### composite index

- 정의: 여러 컬럼을 묶은 인덱스입니다.
- 프로젝트 위치: `(asset_id, metric, event_time DESC)`
- 중요한 이유: 특정 설비/측정값의 최신값과 기간 조회를 빠르게 합니다.
- 코드 경로: `idx_readings_asset_metric_time`

### unique key

- 정의: 중복을 허용하지 않는 key입니다.
- 프로젝트 위치: `(event_time, asset_id, metric)`
- 중요한 이유: 같은 reading이 재처리되어도 한 행으로 유지합니다.
- 코드 경로: `UNIQUE (event_time, asset_id, metric)`

### upsert

- 정의: insert 시 충돌하면 update하는 쓰기 방식입니다.
- 프로젝트 위치: Spark -> TimescaleDB write
- 중요한 이유: at-least-once 재처리에서 중복 결과를 막습니다.
- 코드 경로: `UPSERT_SQL`

### at-least-once

- 정의: 메시지를 최소 한 번 처리하는 보장입니다.
- 프로젝트 위치: Spark checkpoint와 DB write 사이
- 중요한 이유: 실패 시 중복 처리가 생길 수 있으므로 idempotency가 필요합니다.
- 면접 답변: "중복 가능성은 있지만 유실을 줄이는 방향이고, upsert로 결과 중복을 막았습니다."

### exactly-once

- 정의: 메시지를 정확히 한 번만 처리하는 보장입니다.
- 프로젝트 위치: 이 프로젝트는 엄밀한 exactly-once를 구현했다고 주장하지 않습니다.
- 면접 답변: "정확히는 at-least-once 전달에 idempotent sink를 결합해 결과적으로 중복 없는 적재 효과를 냈습니다."

### idempotency

- 정의: 같은 작업을 여러 번 실행해도 결과가 같은 성질입니다.
- 프로젝트 위치: TimescaleDB upsert, Lakehouse 파티션 덮어쓰기
- 코드 경로: `UPSERT_SQL`, `_s3.py` key helpers

### event_time

- 정의: 설비값이 발생한 시간입니다.
- 프로젝트 위치: Reading schema와 TimescaleDB primary time axis
- 중요한 이유: 분석 기준 시간입니다.
- 코드 경로: `Reading`, `readings.event_time`

### late arrival

- 정의: event_time은 과거인데 늦게 도착한 데이터입니다.
- 프로젝트 위치: data quality check
- 중요한 이유: 실시간 대시보드와 배치 집계에 영향을 줄 수 있습니다.
- 코드 경로: `quality.py`, `quality_check.py`

### ingest lag

- 정의: ingest_time - event_time 차이입니다.
- 프로젝트 위치: Silver batch, quality metric
- 중요한 이유: 데이터 지연을 측정합니다.
- 코드 경로: `silver.py`

### Bronze/Silver/Gold

- 정의: Lakehouse 계층입니다.
- Bronze: 원천에 가까운 데이터
- Silver: 정제/품질 flag 추가
- Gold: 분석용 집계
- 코드 경로: `bronze.py`, `silver.py`, `gold.py`

### Parquet

- 정의: 컬럼 기반 파일 포맷입니다.
- 프로젝트 위치: MinIO Lakehouse
- 중요한 이유: 분석 쿼리와 압축 효율에 좋습니다.
- 코드 경로: batch 모듈

### Lakehouse

- 정의: Data Lake와 Warehouse 성격을 섞은 분석 저장 구조입니다.
- 프로젝트 위치: MinIO + Parquet + DuckDB
- 중요한 이유: 장기 보관과 분석 경로를 TimescaleDB와 분리합니다.

### MinIO

- 정의: S3-compatible object storage입니다.
- 프로젝트 위치: Parquet 저장소
- 코드 경로: `_s3.py`, `docker-compose.yml`

### S3-compatible storage

- 정의: S3 API와 호환되는 object storage입니다.
- 프로젝트 위치: MinIO
- 중요한 이유: 로컬에서도 클라우드 object storage와 비슷한 패턴을 재현합니다.

### Polars

- 정의: 빠른 DataFrame 라이브러리입니다.
- 프로젝트 위치: Silver 정제, quality check
- 코드 경로: `silver.py`, `quality.py`

### DuckDB

- 정의: embedded OLAP DB입니다.
- 프로젝트 위치: Gold 집계
- 중요한 이유: Parquet를 직접 읽어 분석 쿼리를 수행합니다.
- 코드 경로: `gold.py`

### httpfs

- 정의: DuckDB가 S3/HTTP 파일 시스템에 접근하기 위한 extension입니다.
- 프로젝트 위치: MinIO Parquet 직접 조회
- 코드 경로: `gold.py`, `_s3.py`

### Airflow DAG

- 정의: 작업 의존성과 스케줄을 정의한 workflow입니다.
- 프로젝트 위치: lakehouse daily, data quality check
- 코드 경로: `platform/orchestration/dags`

### data quality check

- 정의: 결측, 이상치, 지연 도착을 탐지하는 작업입니다.
- 프로젝트 위치: Airflow 10분 주기 DAG
- 코드 경로: `quality_check.py`, `data_quality_check.py`

### Prometheus

- 정의: metric 수집/저장 시스템입니다.
- 프로젝트 위치: collector, streaming, pushgateway scrape
- 코드 경로: `prometheus.yml`

### Grafana

- 정의: dashboard 시각화 도구입니다.
- 프로젝트 위치: TimescaleDB/Prometheus dashboard
- 코드 경로: `platform/monitoring/grafana`

### Pushgateway

- 정의: 짧게 실행되는 batch job metric을 Prometheus가 가져갈 수 있게 임시 저장하는 도구입니다.
- 프로젝트 위치: batch, data quality check
- 코드 경로: `batch/metrics.py`, `docker-compose.yml`

### Docker Compose

- 정의: 여러 컨테이너를 로컬에서 함께 실행하는 도구입니다.
- 프로젝트 위치: `platform/deploy/docker-compose.yml`

### Kubernetes

- 정의: 컨테이너 오케스트레이션 플랫폼입니다.
- 프로젝트 위치: `platform/deploy/k8s/base`

### Kustomize

- 정의: Kubernetes manifest를 조합/변형하는 도구입니다.
- 프로젝트 위치: `kustomization.yaml`

### GitHub Actions

- 정의: GitHub 기반 CI/CD workflow입니다.
- 프로젝트 위치: `.github/workflows/ci.yml`

### Testcontainers

- 정의: 테스트 중 실제 의존성 컨테이너를 띄우는 라이브러리입니다.
- 프로젝트 위치: Java collector integration test
- 코드 경로: `ModbusPollerIntegrationTest.java`

### Pydantic

- 정의: Python data validation 라이브러리입니다.
- 프로젝트 위치: contracts Reading model, FastAPI schema
- 코드 경로: `contracts/reading.py`, `api/schemas.py`

### schema contract

- 정의: 데이터가 가져야 할 필드, 타입, 단위, 범위 규칙입니다.
- 프로젝트 위치: contracts 패키지와 JSON schema

### asset

- 정의: 센서값을 내는 설비 단위입니다.
- 예: `motor-01`, `power-meter-01`
- 코드 경로: `assets.json`

### metric

- 정의: 측정 항목입니다.
- 예: `rpm`, `temperature`, `vibration`
- 코드 경로: `metrics.json`

### unit

- 정의: 측정 단위입니다.
- 예: `rpm`, `degC`, `mm/s`
- 코드 경로: `metrics.json`, `units.py`

---

## 20. 데이터 계약과 스키마 검증

### 쉬운 설명

데이터 계약은 "우리 시스템에 들어와도 되는 데이터의 규칙"입니다. 예를 들어 `motor-01`은 `rpm`, `temperature`, `vibration`을 가질 수 있고, `rpm` 값은 정해진 범위 안에 있어야 합니다. 이 규칙을 어기면 정상 데이터로 처리하지 않고 dead-letter로 보냅니다.

### 실제 코드 흐름

1. `assets.json`에 설비와 metric 목록이 정의됩니다.
2. `metrics.json`에 metric별 unit, scale, value_range가 정의됩니다.
3. Python에서는 `contracts` 패키지가 이 JSON을 읽습니다.
4. Java collector는 Gradle `processResources` 단계에서 JSON 계약 파일을 build resource로 복사합니다.
5. collector의 `ReadingValidator`가 unknown metric과 value range를 검증합니다.
6. 검증 성공 시 `Reading`이 만들어지고, 실패 시 `ValidationResult.violation`이 반환됩니다.
7. `ModbusPoller`가 violation을 `DeadLetterRecord`로 만들어 `readings.dead-letter`에 보냅니다.

### 정상 데이터 예시

```json
{
  "assetId": "motor-01",
  "assetType": "motor",
  "metric": "rpm",
  "value": 1510.0,
  "unit": "rpm",
  "eventTime": "2026-07-02T01:05:30Z",
  "ingestTime": "2026-07-02T01:05:30Z",
  "quality": "ok"
}
```

### 비정상 데이터 예시

```json
{
  "assetId": "motor-01",
  "metric": "unknown_metric",
  "rawValue": 1234,
  "reason": "unknown metric"
}
```

또는 `temperature`가 계약 범위인 `0.0 ~ 120.0`을 벗어나면 violation입니다.

### 면접 답변 예시

"이 프로젝트에서는 데이터 계약을 `contracts` 패키지와 JSON schema로 중앙화했습니다. Python 쪽에서는 Pydantic 모델이 계약을 검증하고, Java collector는 동일한 JSON 계약을 build resource로 복사해 사용합니다. 수집 입구에서 unknown metric이나 범위 위반을 검증하고, 실패한 데이터는 버리지 않고 `readings.dead-letter` topic으로 격리했습니다."

### 꼬리 질문

- Q. schema drift는 어떻게 막나요?
  - A. asset/metric/unit 정의를 `contracts`에 모으고 Java/Python이 같은 원본 JSON을 참조하도록 했습니다.
- Q. 부족한 점은?
  - A. 현재는 JSON 파일 기반이라 schema registry 수준의 호환성 검사는 없습니다. 운영 환경이라면 Confluent Schema Registry나 Protobuf/Avro 호환성 검사를 추가할 수 있습니다.

---

## 21. Kafka 수집 구조

### 확인된 topic

- `readings.raw`
- `readings.dead-letter`

### producer

- 위치: `ModbusPoller.java`
- 메서드: `publish`
- key: `asset.assetId()`
- value: Jackson으로 직렬화한 JSON

### consumer

- 위치: `kafka_to_timescaledb.py`
- 방식: Spark `readStream.format("kafka")`

### Kafka를 둔 이유

DB에 바로 쓰면 collector가 DB 장애에 직접 영향을 받습니다. Kafka를 중간에 두면 수집과 적재를 분리할 수 있고, Spark streaming이 잠시 죽어도 Kafka에 남은 메시지를 다시 처리할 수 있습니다.

### 보장하는 것과 보장하지 않는 것

보장하는 것:

- 정상 데이터와 dead-letter 분리
- asset_id key 기반 partitioning 가능
- downstream과 producer 분리
- Spark checkpoint 기반 재처리

보장하지 않는 것:

- Kafka transaction 기반 end-to-end exactly-once
- schema registry 기반 스키마 호환성 관리
- multi-broker 운영 수준의 replication guarantee는 로컬 compose에서는 제한적입니다.

### 면접 답변 예시

"Kafka는 collector와 streaming 적재 계층을 분리하기 위해 사용했습니다. collector는 Modbus 데이터를 읽고 Kafka에 발행하는 역할만 하고, Spark streaming이 Kafka를 consume해 TimescaleDB에 적재합니다. 이렇게 하면 DB나 Spark가 일시적으로 느려져도 수집 계층과 적재 계층을 분리할 수 있습니다. 중복 처리는 Kafka만으로 해결하지 않고 TimescaleDB unique key와 upsert로 처리했습니다."

---

## 22. Spark Structured Streaming 이해

### 핵심 코드 위치

- `platform/streaming/src/streaming/kafka_to_timescaledb.py`

### 핵심 구현

- `READING_SCHEMA`: Kafka JSON value schema
- `UPSERT_SQL`: TimescaleDB insert/upsert SQL
- `write_partition`: partition별 DB write
- `make_foreach_batch`: micro-batch 처리
- `build_query`: Kafka readStream과 checkpoint 설정
- `ConsumerLagListener`: Kafka lag metric 계산

### checkpoint가 필요한 이유

Spark streaming은 어디까지 처리했는지 알아야 합니다. checkpoint가 없으면 재시작 시 처음부터 다시 읽거나, 어디서부터 읽어야 할지 알기 어렵습니다.

### at-least-once와 upsert

Spark가 batch를 DB에 쓴 뒤 checkpoint 갱신 전에 죽으면, 재시작 시 같은 batch를 다시 처리할 수 있습니다. 이때 일반 insert면 중복 row가 생깁니다. 이 프로젝트는 `(event_time, asset_id, metric)` unique key와 `ON CONFLICT DO UPDATE`를 사용해 같은 reading이 다시 들어와도 하나의 row로 유지합니다.

### late arrival 처리

late arrival은 streaming 적재 자체에서는 event_time 기준으로 저장됩니다. 이후 data quality check에서 `ingest_time - event_time` 기준으로 지연 도착을 탐지합니다.

### 부족한 점

- Kafka transaction 기반 exactly-once는 아닙니다.
- DB write가 partition마다 connection을 열기 때문에 대규모 운영에서는 connection pool이나 batch tuning이 필요할 수 있습니다.
- schema evolution에 대한 자동 호환성 검사는 없습니다.

### 면접 답변 예시

"Spark Structured Streaming은 Kafka를 micro-batch로 읽고 `foreachBatch`에서 TimescaleDB에 upsert합니다. checkpoint는 처리한 offset을 기억하기 위해 필요합니다. 단, DB write 후 checkpoint 갱신 전 장애가 나면 같은 batch가 재처리될 수 있습니다. 그래서 이 프로젝트는 `(event_time, asset_id, metric)` unique key와 upsert를 사용해 같은 메시지가 다시 처리되어도 결과가 중복되지 않도록 했습니다."

---

## 23. TimescaleDB 설계 이해

### 핵심 SQL

- 파일: `platform/storage/sql/001_create_readings_hypertable.sql`

### readings table

핵심 컬럼:

- `event_time`
- `ingest_time`
- `asset_id`
- `asset_type`
- `metric`
- `value`
- `unit`
- `quality`

### hypertable

`event_time` 기준 hypertable입니다.

```sql
SELECT create_hypertable(
    'readings', 'event_time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
```

### unique key

```sql
UNIQUE (event_time, asset_id, metric)
```

의미:

- 같은 시간
- 같은 설비
- 같은 metric

이면 같은 reading으로 간주합니다.

### index

```sql
CREATE INDEX IF NOT EXISTS idx_readings_asset_metric_time
    ON readings (asset_id, metric, event_time DESC);
```

이 인덱스는 latest 조회와 기간 조회에 유리합니다.

### compression

7일 지난 chunk에 compression policy가 걸려 있습니다. segmentby는 `asset_id, metric`, orderby는 `event_time DESC`입니다.

### 면접 답변 예시

"TimescaleDB를 사용한 이유는 이 데이터가 시간 기준으로 계속 쌓이는 시계열 데이터이기 때문입니다. `event_time` 기준 hypertable로 만들고, 자주 조회하는 패턴인 asset_id, metric, event_time 조합에 인덱스를 추가했습니다. 또한 7일 이후 chunk 압축 정책을 설정해 오래된 시계열 데이터의 저장 효율도 고려했습니다."

---

## 24. Batch Lakehouse 이해

### Bronze

- 파일: `batch/bronze.py`
- 입력: TimescaleDB `readings`
- 출력: MinIO `bronze/year=YYYY/month=MM/day=DD/readings.parquet`
- 성격: 원천에 가까운 일 단위 export

### Silver

- 파일: `batch/silver.py`
- 입력: Bronze Parquet
- 처리:
  - `ingest_lag_s` 계산
  - IQR 기반 outlier flag
- 출력: `silver/year=YYYY/month=MM/day=DD/readings_clean.parquet`

### Gold

- 파일: `batch/gold.py`
- 입력: Silver Parquet
- 처리: DuckDB httpfs로 MinIO Parquet 직접 읽기
- 출력: `gold/daily_stats.parquet`
- 집계: day, asset_id, metric 단위 count/avg/min/max/std/outlier count

### TimescaleDB만 쓰지 않은 이유

TimescaleDB는 최신값 조회와 실시간 기간 조회에 적합합니다. 반면 Parquet Lakehouse는 장기 보관, 대량 분석, 컬럼 기반 스캔에 적합합니다. 이 프로젝트는 실시간 조회와 장기 분석 경로를 분리했습니다.

### 면접 답변 예시

"실시간 조회는 TimescaleDB가 담당하고, 장기 분석과 일 단위 집계는 Lakehouse 경로로 분리했습니다. Bronze는 원천 export, Silver는 품질 flag와 ingest lag를 추가한 정제 데이터, Gold는 분석용 일 단위 집계입니다. MinIO를 S3-compatible storage로 사용하고, DuckDB httpfs로 Parquet를 직접 읽어 집계했습니다."

---

## 25. Airflow DAG 이해

### DAG 목록

- `lakehouse_daily`
- `data_quality_check`

### lakehouse_daily

- 파일: `platform/orchestration/dags/lakehouse_pipeline.py`
- schedule: 매일 00:30 UTC
- tasks:
  - `export_bronze`
  - `transform_silver`
  - `aggregate_gold`
- dependency:
  - `export_bronze >> transform_silver >> aggregate_gold`
- retry:
  - retries 3
  - retry_delay 5분

### data_quality_check

- 파일: `platform/orchestration/dags/data_quality_check.py`
- schedule: 10분마다
- task:
  - `quality_check`
- 역할:
  - 최근 readings에서 결측, 이상치, late arrival 탐지
  - 자동 수정은 하지 않고 metric/log로 남김

### Airflow를 쓰는 이유

cron은 단순 스케줄 실행에 가깝지만, Airflow는 task dependency, retry, 실행 이력, 실패 확인, backfill 같은 workflow 관리 기능이 있습니다.

### 면접 답변 예시

"Airflow는 Lakehouse 배치와 data quality check를 스케줄링하기 위해 사용했습니다. lakehouse DAG는 Bronze export, Silver transform, Gold aggregate를 순서대로 실행하고, data quality DAG는 10분마다 최근 데이터를 검사합니다. 특히 실패 재시도와 실행 이력, task dependency를 관리할 수 있다는 점이 cron과 다릅니다."

---

## 26. FastAPI 조회 API 이해

### endpoint

- `GET /health`
- `GET /assets`
- `GET /assets/{asset_id}`
- `GET /readings`
- `GET /readings/latest`
- `GET /readings/aggregate`

### latest 조회

- 파일: `api/queries.py`
- 특정 asset의 metric 최신값을 가져옵니다.
- metric을 생략하면 해당 asset의 모든 metric 최신값을 가져옵니다.

### 기간 조회

- endpoint: `/readings`
- 방식: keyset pagination
- cursor: 마지막으로 받은 `event_time`
- OFFSET을 쓰지 않는 이유: 대량 시계열 데이터에서 뒤 페이지로 갈수록 비용이 커질 수 있기 때문입니다.

### aggregate/downsampling

- endpoint: `/readings/aggregate`
- `choose_bucket_seconds`가 기간과 max_points를 보고 bucket 크기를 정합니다.
- TimescaleDB `time_bucket`으로 집계합니다.

### 면접 답변 예시

"FastAPI는 TimescaleDB에 저장된 데이터를 사용자나 대시보드가 조회하기 위한 계층입니다. 최신값 조회, 기간 조회, 집계 조회를 제공합니다. 기간 조회는 OFFSET이 아니라 event_time 기반 keyset pagination을 사용했고, aggregate API는 조회 기간이 길어질 때 응답 포인트 수를 제한하기 위해 자동 downsampling을 적용했습니다."

---

## 27. 모니터링 구조 이해

### Prometheus

- 설정: `platform/monitoring/prometheus/prometheus.yml`
- 역할: metric scrape

### Collector metric

- `collector_readings_total`
- `collector_last_event_age_seconds`

### Streaming metric

- `streaming_batch_rows_total`
- `streaming_batch_duration_seconds`
- `streaming_consumer_lag_messages`

### Batch/Data quality metric

- Pushgateway를 통해 Prometheus에 전달
- batch row count, success/failure, elapsed time, quality issue count

### Grafana dashboard

- `asset_timeseries.json`
- `pipeline_metrics.json`
- `data_quality.json`

### 면접 답변 예시

"로그만 보면 장애를 사후에 확인하게 됩니다. 이 프로젝트는 collector 처리량, dead-letter 증가, streaming lag, batch 결과, data quality issue를 metric으로 노출해 Grafana에서 볼 수 있게 했습니다. 특히 batch처럼 짧게 실행되는 작업은 Prometheus가 직접 scrape하기 어렵기 때문에 Pushgateway를 사용했습니다."

---

## 28. Docker/Kubernetes 배포 이해

### Docker Compose

목적:

- 로컬에서 전체 스택 실행
- 포트폴리오 데모와 통합 테스트 환경 구성

서비스:

- TimescaleDB, Kafka, MinIO, MongoDB
- simulator, collector, streaming
- Airflow, API, Grafana, Prometheus, Pushgateway

### Kubernetes/Kustomize

목적:

- 운영 배포 구조를 manifest로 표현

구성:

- StatefulSet/PVC가 필요한 컴포넌트: TimescaleDB, Kafka, MongoDB, MinIO, streaming
- Deployment가 적합한 컴포넌트: API, collector, simulator, Grafana, Prometheus 등

### 면접 답변 예시

"Docker Compose는 로컬에서 전체 시스템을 한 번에 띄우기 위한 환경이고, Kubernetes manifest는 운영 배포 구조를 표현하기 위해 추가했습니다. 상태를 가져야 하는 TimescaleDB, Kafka, MinIO 같은 서비스는 PVC와 StatefulSet이 필요하고, stateless API나 collector는 Deployment로 관리할 수 있습니다."

### 부족한 점

- production-grade secret 관리가 아닙니다.
- Helm chart는 없습니다.
- HPA, resource request/limit, network policy, ingress, TLS 같은 운영 요소는 보완 대상입니다.

---

## 29. 테스트와 CI 이해

### Python 테스트

- contracts: schema/model validation
- simulator: generator/modbus integration
- streaming: recovery, partition assignment
- batch: idempotency, quality, key path
- api: pagination, aggregate, downsample, edge case

### Java 테스트

- `ReadingValidatorTest`
- `ModbusPollerIntegrationTest`
- `ManualVerificationAgainstComposeKafkaTest`

### CI

- 파일: `.github/workflows/ci.yml`
- Python job: TimescaleDB/Kafka를 Docker로 띄우고 pytest 실행
- Java job: JDK 17, Gradle test, Testcontainers 사용

### 면접 답변 예시

"테스트는 단위 테스트와 통합 테스트를 나눴습니다. contracts나 downsample처럼 순수 로직은 단위 테스트로 검증하고, Kafka/TimescaleDB가 필요한 부분은 Docker나 Testcontainers를 사용했습니다. GitHub Actions에서는 Python과 Java 테스트를 별도 job으로 분리해 실행합니다."

---

## 30. 장애/복구 시나리오 정리

### Kafka broker 장애

- 문제: collector가 Kafka에 발행하지 못하거나 streaming이 consume하지 못합니다.
- 현재 대응: Docker/k8s restart와 Kafka 재기동 후 producer/consumer 재연결.
- 코드/설정: `docker-compose.yml`, `kafka.yaml`, `application.yml`
- 면접 답변: "Kafka 장애 시 수집 발행이 지연될 수 있습니다. 로컬 compose는 단일 broker라 한계가 있고, 운영이라면 multi-broker replication이 필요합니다."
- 개선 방향: replication factor, multi-broker, alerting 강화

### Spark consumer 강제 종료

- 문제: checkpoint 갱신 전이면 같은 batch가 재처리될 수 있습니다.
- 현재 대응: checkpoint + TimescaleDB upsert
- 코드 위치: `kafka_to_timescaledb.py`, `001_create_readings_hypertable.sql`
- 면접 답변: "같은 batch가 재처리될 수 있다는 점을 인정하고, sink를 idempotent하게 설계했습니다."
- 개선 방향: checkpoint storage 안정화, monitoring alert

### TimescaleDB 일시 중단

- 문제: streaming write와 API query, batch export 실패
- 현재 대응: container restart, Spark query 재시작, checkpoint 재처리
- 코드 위치: `UPSERT_SQL`, Docker/K8s 설정
- 개선 방향: connection retry/backoff, HA PostgreSQL/TimescaleDB

### duplicate message

- 문제: 같은 reading이 여러 번 들어올 수 있습니다.
- 현재 대응: unique key + upsert
- 코드 위치: `UPSERT_SQL`, DB unique key
- 개선 방향: message id 도입, event version 관리

### late arrival data

- 문제: 과거 event_time 데이터가 늦게 도착합니다.
- 현재 대응: TimescaleDB에는 event_time 기준 저장, quality check에서 late 탐지
- 코드 위치: `quality.py`, `quality_check.py`
- 개선 방향: watermark/window aggregation 정책 추가

### invalid schema data

- 문제: 잘못된 metric 또는 범위 위반 데이터
- 현재 대응: collector에서 dead-letter
- 코드 위치: `ReadingValidator.java`, `ModbusPoller.java`
- 개선 방향: DLQ replay tool, schema registry

### dead-letter 증가

- 문제: 설비 오류, 계약 drift, decoder 문제 가능성
- 현재 대응: metric/log로 관찰
- 코드 위치: collector metric, Grafana dashboard
- 개선 방향: alert rule 추가

### batch 실패

- 문제: Bronze/Silver/Gold 일부 단계 실패
- 현재 대응: Airflow retry, task 로그, Pushgateway metric
- 코드 위치: `lakehouse_pipeline.py`
- 개선 방향: 부분 재처리 CLI, data lineage

### Airflow task 실패

- 문제: DAG run 실패, batch 산출물 미갱신
- 현재 대응: retries, Airflow UI에서 확인
- 개선 방향: Slack/Webhook alert

### API 조회 지연

- 문제: 긴 기간 조회, 큰 응답
- 현재 대응: keyset pagination, aggregate downsampling
- 코드 위치: `queries.py`, `downsample.py`
- 개선 방향: cache, materialized view, rate limit

### MinIO 연결 실패

- 문제: batch Parquet read/write 실패
- 현재 대응: batch 실패로 드러남
- 코드 위치: `_s3.py`, Airflow DAG
- 개선 방향: retry, object existence check, replication

### Grafana 지표 이상

- 문제: metric scrape 실패, datasource 연결 실패
- 현재 대응: Prometheus/Grafana health 확인
- 코드 위치: `monitoring`
- 개선 방향: alert rules, dashboard validation

---

## 31. 면접 예상 질문 100개

아래 질문들은 "좋은 답변 방향" 중심으로 정리했습니다. 숫자나 성능 수치는 코드/문서에서 확인한 것만 말하고, 확인하지 못한 것은 추정하지 않는 것이 좋습니다.

### 프로젝트 개요

1. 이 프로젝트를 한 문장으로 설명해보세요.
   - 답변 방향: 산업 시계열 데이터를 수집, 적재, 배치, 조회, 모니터링하는 end-to-end 플랫폼.
   - 주의: "대시보드 만들었습니다"로 축소하지 말기.
   - 꼬리 질문: end-to-end라는 근거는?

2. 왜 이 프로젝트를 만들었나요?
   - 답변 방향: 데이터 엔지니어링 실무 흐름인 수집, 메시징, 저장, 배치, API, 운영을 재현.
   - 주의: 취업용이라고만 말하지 말기.
   - 꼬리 질문: 실제 운영과 다른 점은?

3. 가장 핵심 설계 포인트는 무엇인가요?
   - 답변 방향: 계약 검증, Kafka 분리, checkpoint+upsert 멱등성, Lakehouse 분리.
   - 주의: 기술 나열만 하지 말기.
   - 꼬리 질문: 멱등성은 어디서 보장하나요?

4. 이 프로젝트에서 직접 구현한 부분은 무엇인가요?
   - 답변 방향: simulator, collector, streaming, batch, API, monitoring, deploy, tests.
   - 주의: 외부 도구까지 직접 만들었다고 말하지 말기.
   - 꼬리 질문: Spark 자체를 구현한 건 아니죠?

5. 가장 어려웠던 부분은 무엇인가요?
   - 답변 방향: 장애/재처리 시 중복 적재 방지와 checkpoint/upsert 관계.
   - 주의: 추상적으로 "어려웠습니다"만 말하지 말기.
   - 꼬리 질문: 어떻게 검증했나요?

### 아키텍처

6. 전체 데이터 흐름을 설명해보세요.
   - 답변 방향: simulator -> collector -> Kafka -> Spark -> TimescaleDB -> API/Grafana, batch -> MinIO.
   - 주의: 배치 경로를 빼먹지 말기.
   - 꼬리 질문: Airflow는 어디에 있나요?

7. 실시간 경로와 배치 경로를 왜 분리했나요?
   - 답변 방향: 최신 조회는 DB, 장기 분석은 Parquet Lakehouse가 적합.
   - 주의: 둘 다 그냥 저장소라고 말하지 말기.
   - 꼬리 질문: 작은 규모에서는 과한 설계 아닌가요?

8. collector와 streaming을 나눈 이유는?
   - 답변 방향: 수집과 적재 책임 분리, Kafka buffering.
   - 주의: 언어가 달라서만이라고 말하지 말기.
   - 꼬리 질문: 하나로 합치면 문제는?

9. 이 시스템에서 병목이 생길 만한 곳은?
   - 답변 방향: Kafka, Spark micro-batch, DB write, API range query, MinIO batch IO.
   - 주의: 무조건 Spark라고 단정하지 말기.
   - 꼬리 질문: 어떤 metric으로 확인하나요?

10. 데이터 유실을 어떻게 줄였나요?
    - 답변 방향: Kafka buffering, Spark checkpoint, DB upsert, batch idempotency.
    - 주의: "유실 0 보장"처럼 과장하지 말기.
    - 꼬리 질문: 보장하지 못하는 구간은?

### Kafka

11. Kafka를 왜 사용했나요?
    - 답변 방향: producer/consumer decoupling, buffering, 재처리 기반.
    - 주의: "빠르니까"만 말하지 말기.
    - 꼬리 질문: Redis Stream과 비교하면?

12. topic은 무엇이 있나요?
    - 답변 방향: `readings.raw`, `readings.dead-letter`.
    - 주의: 존재하지 않는 topic을 만들지 말기.
    - 꼬리 질문: dead-letter는 언제 쓰나요?

13. Kafka key는 무엇인가요?
    - 답변 방향: asset_id.
    - 주의: 코드 근거는 `ModbusPoller.publish(topic, asset.assetId(), ...)`.
    - 꼬리 질문: 왜 asset_id를 key로 쓰나요?

14. 메시지 value schema는?
    - 답변 방향: Reading JSON, assetId/assetType/metric/value/unit/eventTime/ingestTime/quality.
    - 주의: Avro/Protobuf 사용한다고 말하지 말기.
    - 꼬리 질문: schema registry를 쓰지 않은 한계는?

15. Kafka 장애 시 어떻게 되나요?
    - 답변 방향: producer 연결 실패/재시도, 로컬 단일 broker 한계, 운영은 multi-broker 필요.
    - 주의: 완전 무중단이라고 말하지 말기.
    - 꼬리 질문: replication factor는?

16. 메시지 중복은 Kafka에서 막나요?
    - 답변 방향: Kafka가 아니라 sink의 unique key/upsert로 처리.
    - 주의: Kafka exactly-once라고 답하지 말기.
    - 꼬리 질문: producer idempotence는 설정했나요?

17. dead-letter topic을 둔 이유는?
    - 답변 방향: 잘못된 데이터를 버리지 않고 격리/추적.
    - 주의: 정상 파이프라인에서 같이 처리하지 말기.
    - 꼬리 질문: DLQ replay는 있나요?

18. broker가 느려지면 어떤 지표를 보나요?
    - 답변 방향: consumer lag, collector 발행 오류, Kafka health.
    - 주의: API latency만 보지 말기.
    - 꼬리 질문: lag metric은 어디서 계산하나요?

### Spark Streaming

19. Spark Structured Streaming을 왜 사용했나요?
    - 답변 방향: Kafka stream을 micro-batch로 안정 처리하고 checkpoint 지원.
    - 주의: 단순 batch job처럼 설명하지 말기.
    - 꼬리 질문: Flink와 비교하면?

20. micro-batch는 무엇인가요?
    - 답변 방향: streaming 데이터를 작은 batch 단위로 묶어 처리.
    - 주의: record 하나씩 처리한다고 말하지 말기.
    - 꼬리 질문: trigger interval은?

21. checkpoint는 왜 필요한가요?
    - 답변 방향: 처리 offset/상태를 저장해 재시작 시 이어서 처리.
    - 주의: DB 백업과 혼동하지 말기.
    - 꼬리 질문: checkpoint가 깨지면?

22. foreachBatch를 쓴 이유는?
    - 답변 방향: micro-batch마다 커스텀 DB upsert 로직 실행.
    - 주의: Spark JDBC sink만 썼다고 말하지 말기.
    - 꼬리 질문: foreachPartition은 어디서 쓰나요?

23. Spark job이 죽으면 어떻게 되나요?
    - 답변 방향: checkpoint 기준 재시작, 같은 batch 재처리 가능, upsert로 중복 방지.
    - 주의: 절대 중복이 발생하지 않는다고 단정하지 말기. 결과 중복을 막는 구조입니다.
    - 꼬리 질문: DB write 후 checkpoint 전 장애는?

24. at-least-once란?
    - 답변 방향: 최소 한 번 처리. 장애 시 중복 가능.
    - 주의: exactly-once와 혼동하지 말기.
    - 꼬리 질문: 왜 이 프로젝트에서 충분한가요?

25. exactly-once를 구현했나요?
    - 답변 방향: 엄밀한 end-to-end exactly-once는 아니고, idempotent sink로 결과 중복 방지.
    - 주의: "네"라고 단정하면 위험.
    - 꼬리 질문: 진짜 exactly-once를 하려면?

26. upsert는 어디서 하나요?
    - 답변 방향: `kafka_to_timescaledb.py`의 `UPSERT_SQL`.
    - 주의: API에서 하는 게 아님.
    - 꼬리 질문: conflict key는?

27. late arrival은 어떻게 처리하나요?
    - 답변 방향: event_time 기준 저장, quality check에서 late 탐지.
    - 주의: streaming에서 자동 보정한다고 말하지 말기.
    - 꼬리 질문: window aggregation이면?

28. streaming lag는 어떻게 측정하나요?
    - 답변 방향: `ConsumerLagListener`가 Kafka latest offset과 endOffset 차이를 계산.
    - 주의: DB row count로만 보지 말기.
    - 꼬리 질문: Prometheus metric 이름은?

### TimescaleDB

29. 왜 TimescaleDB인가요?
    - 답변 방향: PostgreSQL 기반, time-series hypertable, time_bucket, compression.
    - 주의: 그냥 익숙해서라고 말하지 말기.
    - 꼬리 질문: InfluxDB와 비교하면?

30. hypertable이 무엇인가요?
    - 답변 방향: 시간 기준 chunk로 나뉘는 TimescaleDB 테이블.
    - 주의: 일반 partition table과 같다고만 말하지 말기.
    - 꼬리 질문: time column은?

31. unique key는 무엇인가요?
    - 답변 방향: `(event_time, asset_id, metric)`.
    - 주의: ingest_time을 key로 넣었다고 말하지 말기.
    - 꼬리 질문: 왜 ingest_time이 아닌가요?

32. index는 어떻게 설계했나요?
    - 답변 방향: `asset_id, metric, event_time DESC`.
    - 주의: 모든 컬럼에 index를 건다고 말하지 말기.
    - 꼬리 질문: latest query에 왜 유리한가요?

33. compression policy는?
    - 답변 방향: 7일 지난 chunk 압축, segmentby asset_id/metric.
    - 주의: 실시간 최신 데이터까지 모두 압축한다고 말하지 말기.
    - 꼬리 질문: 압축의 trade-off는?

34. latest 조회는 어떻게 하나요?
    - 답변 방향: metric별 최신 event_time DESC, DISTINCT ON 또는 LIMIT.
    - 주의: 전체 scan이라고 말하지 말기.
    - 꼬리 질문: 인덱스가 어떻게 도움되나요?

35. downsampling은 어디서 하나요?
    - 답변 방향: API에서 bucket seconds 선택 후 TimescaleDB `time_bucket`.
    - 주의: Grafana에서만 한다고 말하지 말기.
    - 꼬리 질문: max_points가 왜 필요하죠?

36. TimescaleDB 병목은?
    - 답변 방향: write throughput, index overhead, long range aggregation.
    - 주의: 압축하면 모든 문제 해결이라고 말하지 말기.
    - 꼬리 질문: 개선 방안은?

### Lakehouse

37. Lakehouse를 왜 추가했나요?
    - 답변 방향: 장기 보관/분석을 TimescaleDB와 분리.
    - 주의: DB가 부족해서라고만 말하지 말기.
    - 꼬리 질문: 작은 데이터면 과한가요?

38. Bronze는 무엇인가요?
    - 답변 방향: TimescaleDB에서 날짜별로 export한 원천에 가까운 Parquet.
    - 주의: 정제 완료 데이터라고 말하지 말기.
    - 꼬리 질문: 경로는?

39. Silver는 무엇인가요?
    - 답변 방향: ingest_lag, outlier flag가 추가된 정제 데이터.
    - 주의: row를 무조건 삭제한다고 말하지 말기.
    - 꼬리 질문: 왜 flag만 두나요?

40. Gold는 무엇인가요?
    - 답변 방향: 일 단위 분석용 aggregate.
    - 주의: 원본 보관이라고 말하지 말기.
    - 꼬리 질문: 어떤 집계를 만드나요?

41. 왜 Parquet인가요?
    - 답변 방향: 컬럼 기반, 압축 효율, 분석 쿼리에 적합.
    - 주의: JSON보다 보기 쉬워서라고 하지 말기.
    - 꼬리 질문: row-based 포맷과 차이는?

42. DuckDB의 역할은?
    - 답변 방향: MinIO Parquet를 httpfs로 직접 읽어 Gold 집계 생성.
    - 주의: 서버형 DB로 띄웠다고 말하지 말기.
    - 꼬리 질문: Spark batch로 하지 않은 이유는?

43. Polars의 역할은?
    - 답변 방향: Silver 정제와 quality 계산.
    - 주의: API 응답용이라고 말하지 말기.
    - 꼬리 질문: Pandas와 비교하면?

44. 배치 재실행 시 중복은?
    - 답변 방향: 같은 날짜/key에 덮어쓰기 방식이라 산출물 중복을 줄임.
    - 주의: 모든 race condition이 없다고 말하지 말기.
    - 꼬리 질문: 동시 실행이면?

### Airflow

45. Airflow를 왜 사용했나요?
    - 답변 방향: task dependency, retry, schedule, history 관리.
    - 주의: cron과 같다고 말하지 말기.
    - 꼬리 질문: cron과 차이는?

46. DAG는 무엇이 있나요?
    - 답변 방향: `lakehouse_daily`, `data_quality_check`.
    - 주의: 없는 DAG 만들지 말기.
    - 꼬리 질문: 각 schedule은?

47. lakehouse_daily task는?
    - 답변 방향: Bronze -> Silver -> Gold.
    - 주의: 순서 반대로 말하지 말기.
    - 꼬리 질문: 실패하면?

48. data_quality_check는 무엇을 보나요?
    - 답변 방향: 최근 데이터의 missing gaps, outliers, late arrivals.
    - 주의: 자동 수정한다고 말하지 말기.
    - 꼬리 질문: 왜 자동 수정하지 않나요?

49. Airflow 실패는 어떻게 확인하나요?
    - 답변 방향: Airflow UI/log, Pushgateway/Prometheus metric.
    - 주의: 그냥 로그만 본다고 말하지 말기.
    - 꼬리 질문: 알림은 있나요?

### FastAPI

50. API가 필요한 이유는?
    - 답변 방향: 저장소를 직접 노출하지 않고 조회 인터페이스 제공.
    - 주의: Swagger 보여주기용이라고 하지 말기.
    - 꼬리 질문: Grafana와 API 역할 차이?

51. endpoint를 설명해보세요.
    - 답변 방향: assets, readings, latest, aggregate, health.
    - 주의: batch endpoint가 있다고 말하지 말기.
    - 꼬리 질문: response schema는?

52. keyset pagination을 쓴 이유는?
    - 답변 방향: OFFSET보다 대량 시계열에서 효율적.
    - 주의: 무조건 모든 상황에서 낫다고 말하지 말기.
    - 꼬리 질문: 단점은?

53. aggregate API는 어떻게 동작하나요?
    - 답변 방향: bucket seconds 선택 후 `time_bucket` 집계.
    - 주의: Python에서 모든 row를 가져와 집계한다고 말하지 말기.
    - 꼬리 질문: max_points는?

54. API validation은 어디서 하나요?
    - 답변 방향: `validation.py`에서 asset/metric/time range 확인.
    - 주의: DB error에만 맡긴다고 말하지 말기.
    - 꼬리 질문: 없는 asset이면?

55. API 성능 개선 방향은?
    - 답변 방향: cache, continuous aggregate, query limit, materialized view.
    - 주의: 서버만 키운다고 하지 말기.
    - 꼬리 질문: 병목을 어떻게 측정?

### 모니터링

56. 왜 모니터링이 필요한가요?
    - 답변 방향: 데이터 파이프라인은 조용히 지연/누락될 수 있기 때문.
    - 주의: 서버 CPU만 보겠다고 하지 말기.
    - 꼬리 질문: 어떤 데이터 품질 지표?

57. collector metric은?
    - 답변 방향: success/dead_letter/poll_failure, last_event_age.
    - 주의: 코드에 없는 metric 말하지 말기.
    - 꼬리 질문: dead-letter 증가 의미?

58. streaming metric은?
    - 답변 방향: batch rows, duration, consumer lag.
    - 주의: Kafka lag만 보면 충분하다고 말하지 말기.
    - 꼬리 질문: batch duration 증가면?

59. Pushgateway를 왜 쓰나요?
    - 답변 방향: 짧게 끝나는 batch job metric 전달.
    - 주의: 모든 서비스 metric에 Pushgateway 쓴다고 말하지 말기.
    - 꼬리 질문: long-running service는?

60. Grafana dashboard는 무엇을 보여주나요?
    - 답변 방향: asset timeseries, pipeline metrics, data quality.
    - 주의: 그냥 예쁜 화면이라고 말하지 말기.
    - 꼬리 질문: 장애 시 어떤 dashboard?

### Docker/Kubernetes

61. Docker Compose의 역할은?
    - 답변 방향: 로컬 전체 스택 실행.
    - 주의: 운영용 완성 배포라고 말하지 말기.
    - 꼬리 질문: compose 한계?

62. 컨테이너를 나눈 기준은?
    - 답변 방향: 저장소, 메시징, 수집, 처리, API, 운영 계층별 책임 분리.
    - 주의: 무작정 많이 나눴다고 말하지 말기.
    - 꼬리 질문: 합칠 수 있는 것은?

63. Kubernetes manifest를 둔 이유는?
    - 답변 방향: 운영 배포 구조를 표현하고 Stateful/Stateless 구분.
    - 주의: 실제 production 운영 중이라고 과장하지 말기.
    - 꼬리 질문: 보완할 운영 요소?

64. StatefulSet과 Deployment 차이는?
    - 답변 방향: identity/storage가 필요한 서비스는 StatefulSet, stateless는 Deployment.
    - 주의: 모든 DB를 Deployment로 둔다고 말하지 말기.
    - 꼬리 질문: streaming은 왜 stateful?

65. Kustomize는 왜 쓰나요?
    - 답변 방향: manifest 묶음과 환경별 변경 관리.
    - 주의: Helm과 같다고 말하지 말기.
    - 꼬리 질문: Helm과 차이는?

### 테스트/CI

66. 테스트 전략은?
    - 답변 방향: 순수 로직은 단위, 외부 의존성은 통합 테스트.
    - 주의: 테스트 많다고만 말하지 말기.
    - 꼬리 질문: 가장 중요한 테스트는?

67. Testcontainers를 왜 쓰나요?
    - 답변 방향: 실제 Kafka 등 의존성을 테스트 시 컨테이너로 띄움.
    - 주의: mock만 썼다고 말하지 말기.
    - 꼬리 질문: 단점은?

68. CI는 무엇을 하나요?
    - 답변 방향: Python pytest, Java Gradle test, TimescaleDB/Kafka 준비.
    - 주의: 배포까지 자동화했다고 말하지 말기.
    - 꼬리 질문: CD가 있나요?

69. streaming recovery는 어떻게 테스트하나요?
    - 답변 방향: recovery 관련 테스트와 문서, 강제 종료 시나리오.
    - 주의: 모든 장애가 자동 테스트라고 말하지 말기.
    - 꼬리 질문: 로컬 수동 검증은?

70. 테스트 부족한 점은?
    - 답변 방향: 대규모 부하, multi-broker, production k8s e2e는 보완 필요.
    - 주의: 완벽하다고 말하지 말기.
    - 꼬리 질문: 우선순위는?

### 장애 복구

71. Spark가 죽으면 데이터가 유실되나요?
    - 답변 방향: checkpoint 기준 재처리, upsert로 결과 중복 방지.
    - 주의: 무조건 유실 0이라고 말하지 말기.
    - 꼬리 질문: checkpoint storage 장애는?

72. DB가 죽으면?
    - 답변 방향: write 실패로 streaming query 영향, 재시작 후 checkpoint 재처리.
    - 주의: Kafka가 DB 장애를 해결한다고 단정하지 말기.
    - 꼬리 질문: retry는?

73. Kafka가 죽으면?
    - 답변 방향: producer/consumer 연결 문제, 로컬 단일 broker 한계.
    - 주의: 운영 고가용성 보장이라고 말하지 말기.
    - 꼬리 질문: multi-broker 구성은?

74. invalid data가 들어오면?
    - 답변 방향: collector validation 후 dead-letter.
    - 주의: DB에 넣고 나중에 처리한다고 말하지 말기.
    - 꼬리 질문: DLQ 재처리는?

75. batch가 중간 실패하면?
    - 답변 방향: Airflow retry, 실패 task부터 확인/재실행.
    - 주의: 자동으로 모든 산출물이 롤백된다고 말하지 말기.
    - 꼬리 질문: idempotency는?

### 데이터 정합성

76. event_time과 ingest_time 차이는?
    - 답변 방향: 발생 시간과 수집 시간.
    - 주의: 같은 시간이라고 단정하지 말기.
    - 꼬리 질문: late arrival 계산은?

77. 데이터 중복은 어떻게 막나요?
    - 답변 방향: TimescaleDB unique key와 upsert.
    - 주의: Kafka에서 완전히 막는다고 하지 말기.
    - 꼬리 질문: key 설계 변경이 필요하면?

78. outlier는 어떻게 처리하나요?
    - 답변 방향: Silver/quality check에서 IQR 기반 flag.
    - 주의: 삭제한다고 말하지 말기.
    - 꼬리 질문: 왜 삭제하지 않나요?

79. missing gap은 어떻게 찾나요?
    - 답변 방향: quality check에서 최근 readings 간 시간 간격 검사.
    - 주의: DB constraint로 막는다고 말하지 말기.
    - 꼬리 질문: 센서가 원래 멈추면?

80. schema drift는?
    - 답변 방향: contracts 중앙화로 줄이지만 registry는 없음.
    - 주의: 완벽히 방지한다고 말하지 말기.
    - 꼬리 질문: 운영 개선은?

### 성능 최적화

81. 조회 성능을 위해 한 일은?
    - 답변 방향: TimescaleDB hypertable, composite index, downsampling.
    - 주의: 캐시 있다고 말하지 말기.
    - 꼬리 질문: 더 개선하려면?

82. write 성능 병목은?
    - 답변 방향: DB connection/write batch, index overhead, Spark partition.
    - 주의: Spark만 탓하지 말기.
    - 꼬리 질문: 측정 지표?

83. API 응답이 느리면?
    - 답변 방향: query plan, index, limit, downsampling, cache.
    - 주의: 서버 scale-out만 말하지 말기.
    - 꼬리 질문: 어떤 endpoint부터?

84. Lakehouse 성능은 어떻게 보나요?
    - 답변 방향: Parquet file size, partition pruning, DuckDB query time.
    - 주의: row count만 보지 말기.
    - 꼬리 질문: small files 문제?

85. Kafka lag가 증가하면?
    - 답변 방향: consumer 처리 속도, DB write, broker 상태, partition 확인.
    - 주의: producer만 줄인다고 하지 말기.
    - 꼬리 질문: scale-out은?

### 신입 개발자 관점의 개선

86. 이 프로젝트의 부족한 점은?
    - 답변 방향: schema registry, HA, alert rules, secrets, load test.
    - 주의: 부족한 점 없다고 말하지 말기.
    - 꼬리 질문: 가장 먼저 개선할 것은?

87. 운영 투입 전 필요한 것은?
    - 답변 방향: 보안, HA, backup, observability alert, load test, IaC.
    - 주의: Docker Compose로 충분하다고 하지 말기.
    - 꼬리 질문: secret 관리는?

88. 왜 Java와 Python을 같이 썼나요?
    - 답변 방향: collector는 Spring/JVM 운영 친화, data stack은 Python 생태계 활용.
    - 주의: 그냥 둘 다 보여주려고만 말하지 말기.
    - 꼬리 질문: 하나로 통일한다면?

89. 가장 자신 있게 설명할 수 있는 파일은?
    - 답변 방향: `kafka_to_timescaledb.py`, `ModbusPoller.java`, DB schema 중 하나.
    - 주의: 파일을 못 가리키면 약해 보임.
    - 꼬리 질문: 핵심 함수는?

90. 포트폴리오로서 강점은?
    - 답변 방향: 수집부터 운영까지 연결했고 장애/정합성을 고려.
    - 주의: 화면이 화려하다고만 말하지 말기.
    - 꼬리 질문: 실무와 차이?

### 추가 꼬리 질문

91. MongoDB는 현재 어디에 쓰이나요?
    - 답변 방향: compose/k8s에는 있으나 핵심 경로 코드에서 적극 사용되지는 않습니다. 현재 구조상 보완/확장 여지입니다.
    - 주의: 쓰고 있다고 과장하지 말기.
    - 꼬리 질문: 왜 남아 있나요?

92. Streamlit demo는 실제 파이프라인인가요?
    - 답변 방향: 포트폴리오 시각화용입니다. Demo mode는 생성 데이터, Live mode는 FastAPI 호출.
    - 주의: Streamlit이 Kafka를 직접 읽는다고 말하지 말기.
    - 꼬리 질문: Cloud에서 Live API는?

93. Grafana와 Streamlit 차이는?
    - 답변 방향: Grafana는 운영 모니터링, Streamlit은 포트폴리오 데모.
    - 주의: 둘 중 하나만 있으면 된다고 단정하지 말기.
    - 꼬리 질문: 면접 데모에 왜 Streamlit?

94. 데이터 품질 체크가 자동 보정하지 않는 이유는?
    - 답변 방향: 원천 데이터 변조를 피하고 감지/관찰에 집중.
    - 주의: 구현 못해서라고만 말하지 말기.
    - 꼬리 질문: 자동 보정이 필요한 경우?

95. DLQ 데이터는 어떻게 활용하나요?
    - 답변 방향: 현재는 격리/관찰 중심. 운영 개선으로 replay/triage tool 필요.
    - 주의: 이미 재처리 자동화가 있다고 말하지 말기.
    - 꼬리 질문: replay 설계는?

96. backfill은 어디에 있나요?
    - 답변 방향: `platform/storage/src/storage/backfill.py`, Airflow catchup도 관련.
    - 주의: streaming backfill과 batch backfill을 혼동하지 말기.
    - 꼬리 질문: idempotency는?

97. CI에서 모든 장애 시나리오를 검증하나요?
    - 답변 방향: 일부는 자동, 일부는 문서/로컬 수동 검증입니다.
    - 주의: 전부 자동화했다고 말하지 말기.
    - 꼬리 질문: 자동화 우선순위?

98. 보안 측면 보완점은?
    - 답변 방향: secret 관리, TLS, auth, network policy, least privilege.
    - 주의: 기본 계정으로 충분하다고 하지 말기.
    - 꼬리 질문: API 인증은?

99. 확장성을 높이려면?
    - 답변 방향: Kafka partition, Spark replicas, DB tuning, object storage partition, API cache.
    - 주의: replica만 늘리면 된다고 말하지 말기.
    - 꼬리 질문: bottleneck에 따라 다르죠?

100. 이 프로젝트를 다시 만든다면 무엇을 바꾸겠나요?
    - 답변 방향: schema registry, DLQ replay, alert rules, load test, production secrets부터 보완.
    - 주의: 전부 갈아엎겠다고 하지 말기.
    - 꼬리 질문: 왜 그 순서인가요?

---

## 32. 내 말투용 면접 답변 스크립트

### 프로젝트 소개

"제가 만든 프로젝트는 산업 설비에서 계속 발생하는 센서 데이터를 수집하고, 실시간으로 저장하고, 나중에 분석할 수 있게 만든 데이터 플랫폼입니다. 단순히 API만 만든 게 아니라 Modbus 시뮬레이터, Java collector, Kafka, Spark Streaming, TimescaleDB, Lakehouse 배치, FastAPI, 모니터링, 배포 구성까지 한 번에 연결했습니다."

### Kafka를 쓴 이유

"DB에 바로 쓰면 수집기와 DB가 강하게 묶입니다. DB가 느려지거나 장애가 나면 수집까지 같이 흔들릴 수 있습니다. 그래서 Kafka를 중간에 두고 collector는 Kafka에 안정적으로 발행하는 역할, Spark는 Kafka에서 읽어 DB에 적재하는 역할로 나눴습니다."

### 중복 데이터 처리

"이 프로젝트는 엄밀한 end-to-end exactly-once라고 말하기보다는 at-least-once 처리에 idempotent sink를 붙인 구조입니다. Spark가 같은 batch를 다시 처리할 수 있기 때문에 TimescaleDB에 `(event_time, asset_id, metric)` unique key를 두고 upsert를 사용했습니다. 그래서 같은 reading이 다시 들어와도 결과 row는 중복되지 않게 설계했습니다."

### TimescaleDB를 쓴 이유

"데이터가 시간 기준으로 계속 쌓이는 시계열 데이터라서 TimescaleDB를 선택했습니다. hypertable로 시간 기준 chunking을 하고, 자주 조회하는 asset_id, metric, event_time 조합에 인덱스를 걸었습니다. 최신값 조회와 기간 집계에 맞춘 저장소로 설계했습니다."

### Lakehouse를 둔 이유

"TimescaleDB는 실시간 최신 조회에는 좋지만, 장기 보관이나 대량 분석까지 모두 맡기면 부담이 커질 수 있습니다. 그래서 TimescaleDB에서 일 단위로 Bronze Parquet를 만들고, Silver에서 품질 flag를 붙이고, Gold에서 분석용 집계를 만드는 Lakehouse 경로를 따로 뒀습니다."

### 부족한 부분 말하기

"포트폴리오 프로젝트라 운영 수준의 모든 요소가 완성된 것은 아닙니다. 예를 들어 schema registry, DLQ replay 도구, production secret 관리, multi-broker Kafka, alert rule, 부하 테스트는 추가 보완이 필요합니다. 대신 현재 프로젝트에서는 그 전 단계인 구조와 데이터 정합성, 장애 재처리 흐름을 코드로 검증하는 데 집중했습니다."

---

## 33. 부족한 부분과 개선 방향

### Schema Registry 부재

- 현재: JSON 계약 파일과 Pydantic/Java validation
- 한계: schema evolution 호환성 자동 검증 부족
- 개선: Avro/Protobuf + Schema Registry

### DLQ replay 도구 부재

- 현재: dead-letter topic으로 격리
- 한계: 재처리 자동화 없음
- 개선: DLQ triage UI 또는 replay CLI

### Kafka HA 부족

- 현재: 로컬 compose 기준 단일 broker
- 한계: broker 장애에 취약
- 개선: multi-broker, replication factor, ISR 설정

### 운영 보안 부족

- 현재: demo용 기본 계정/secret
- 한계: production 사용 불가
- 개선: Kubernetes Secret, Vault, TLS, API auth

### Alert rule 부족

- 현재: metric과 dashboard 중심
- 한계: 사람이 dashboard를 봐야 함
- 개선: Prometheus alert rule, Slack/Webhook 연동

### 부하 테스트 부족

- 현재: 기능/통합 테스트 중심
- 한계: 처리량 한계 수치 부족
- 개선: k6/Locust, Kafka load, DB query benchmark 자동화

---

## 34. 실습 과제 목록

### 과제 1. Kafka topic 하나 추가하기

- 목적: Kafka topic 설정과 producer/consumer 흐름 이해
- 수정 파일: `KafkaTopics.java`, collector publish 로직, compose/kafka 설정 필요 시
- 예상 결과: 새 topic에 메시지가 발행됨
- 실패 시 확인: topic list, collector log, Kafka bootstrap
- 완료 후 설명: "topic을 추가하려면 상수, 발행 조건, consumer 처리 범위를 함께 봐야 합니다."

### 과제 2. dead-letter 메시지 재처리 스크립트 만들기

- 목적: DLQ 운영 흐름 이해
- 수정 파일: 신규 Python script 또는 `platform/batch` utility
- 예상 결과: DLQ 메시지를 읽어 reason별 count 출력
- 실패 시 확인: Kafka connection, topic name
- 완료 후 설명: "DLQ는 버리는 공간이 아니라 triage와 replay 후보 저장소입니다."

### 과제 3. TimescaleDB index 추가 후 query 비교

- 목적: query pattern과 index 이해
- 수정 파일: SQL migration 또는 benchmark script
- 예상 결과: EXPLAIN/실행 시간 비교
- 실패 시 확인: query plan, index 존재 여부
- 완료 후 설명: "인덱스는 조회 패턴에 맞춰 설계해야 합니다."

### 과제 4. Airflow DAG task 하나 추가

- 목적: DAG dependency와 XCom 이해
- 수정 파일: `lakehouse_pipeline.py`
- 예상 결과: Gold 이후 검증 task 실행
- 실패 시 확인: Airflow import error, task log
- 완료 후 설명: "Airflow는 단순 실행이 아니라 dependency와 retry 관리가 핵심입니다."

### 과제 5. FastAPI endpoint 하나 추가

- 목적: API router, validation, query 흐름 이해
- 수정 파일: `readings.py`, `queries.py`, `schemas.py`
- 예상 결과: asset별 metric summary 반환
- 실패 시 확인: response_model, SQL parameter
- 완료 후 설명: "API는 DB schema를 그대로 노출하지 않고 사용 목적에 맞춘 조회 인터페이스입니다."

### 과제 6. Grafana metric 하나 추가

- 목적: metric instrumentation 이해
- 수정 파일: collector/streaming metric 또는 dashboard JSON
- 예상 결과: Grafana dashboard에 새 지표 표시
- 실패 시 확인: Prometheus target, metric name
- 완료 후 설명: "운영에서는 로그보다 지표 기반 관찰이 중요합니다."

### 과제 7. Spark checkpoint 삭제 후 재처리 결과 확인

- 목적: checkpoint와 upsert 관계 이해
- 수정 파일: 없음. 로컬 환경에서 checkpoint volume 조작
- 예상 결과: 재처리되어도 unique key/upsert로 결과 중복 억제
- 실패 시 확인: DB row count, unique constraint
- 완료 후 설명: "checkpoint가 처리 위치를 기억하고, upsert가 결과 멱등성을 보완합니다."

### 과제 8. invalid schema 데이터 넣고 DLQ 확인

- 목적: validation과 DLQ 이해
- 수정 파일: 테스트 또는 수동 producer
- 예상 결과: 정상 topic이 아니라 dead-letter topic으로 이동
- 실패 시 확인: validator 조건, topic name
- 완료 후 설명: "수집 입구에서 잘못된 데이터를 격리해야 downstream 오염을 막을 수 있습니다."

---

## 35. 매일 공부할 7일 학습 계획

### Day 1. 큰 그림 말하기

- 읽기: `README.md`, `architecture.md`
- 실습: Streamlit demo와 Swagger 화면 열기
- 말하기 목표: 30초 설명을 끊기지 않고 말하기
- 확인 질문: 실시간 경로와 배치 경로를 분리해 설명할 수 있는가?

### Day 2. contracts와 collector

- 읽기: `assets.json`, `metrics.json`, `ReadingValidator.java`, `ModbusPoller.java`
- 실습: 정상/비정상 데이터 예시 말하기
- 말하기 목표: "왜 DLQ가 필요한가" 답하기
- 확인 질문: schema drift를 어떻게 줄였는가?

### Day 3. Kafka와 Spark

- 읽기: `KafkaTopics.java`, `kafka_to_timescaledb.py`
- 실습: `UPSERT_SQL`, checkpoint 설정 찾기
- 말하기 목표: at-least-once와 idempotency 설명
- 확인 질문: Spark가 죽었다가 살아나면 어떤 일이 생기는가?

### Day 4. TimescaleDB

- 읽기: `001_create_readings_hypertable.sql`, `queries.py`
- 실습: unique key, index, compression 문장으로 설명
- 말하기 목표: 왜 TimescaleDB인지 답하기
- 확인 질문: latest query와 range query가 어떻게 다른가?

### Day 5. Lakehouse와 Airflow

- 읽기: `bronze.py`, `silver.py`, `gold.py`, `lakehouse_pipeline.py`
- 실습: Bronze/Silver/Gold 예시 그리기
- 말하기 목표: 왜 Parquet/DuckDB/Polars인지 답하기
- 확인 질문: batch 실패 시 어떻게 재실행되는가?

### Day 6. API와 모니터링

- 읽기: `readings.py`, `downsample.py`, `prometheus.yml`, dashboard JSON
- 실습: `/readings/latest`, `/readings/aggregate` 호출
- 말하기 목표: keyset pagination과 downsampling 설명
- 확인 질문: dead-letter 증가와 streaming lag 증가는 각각 무슨 의미인가?

### Day 7. 배포/테스트/모의면접

- 읽기: `docker-compose.yml`, `k8s/base/*.yaml`, `ci.yml`, 주요 테스트
- 실습: 면접 질문 100개 중 20개 랜덤 답변
- 말하기 목표: 부족한 부분과 개선 방향을 솔직하게 말하기
- 확인 질문: 이 프로젝트를 운영 환경에 올리려면 무엇을 보완해야 하는가?

---

## 36. 최종 암기용 핵심 문장

1. 이 프로젝트는 산업 시계열 데이터를 대상으로 한 end-to-end 데이터 플랫폼입니다.
2. 수집과 적재를 Kafka로 분리해 producer와 consumer의 책임을 나눴습니다.
3. Spark Structured Streaming은 checkpoint 기반으로 재처리 가능하게 만들었습니다.
4. 중복 처리는 Kafka가 아니라 TimescaleDB unique key와 upsert로 해결했습니다.
5. TimescaleDB는 실시간 조회, Lakehouse는 장기 분석과 배치 집계를 담당합니다.
6. Bronze/Silver/Gold 구조로 원천, 정제, 집계 데이터를 분리했습니다.
7. Airflow는 배치 의존성, retry, 실행 이력을 관리합니다.
8. Prometheus/Grafana는 처리량, lag, dead-letter, data quality issue를 관찰합니다.
9. Docker Compose는 로컬 실행, Kubernetes manifest는 운영 배포 구조 표현입니다.
10. 현재 한계는 schema registry, DLQ replay, HA, 보안, alert rule, 부하 테스트이며 개선 방향도 명확히 알고 있습니다.
