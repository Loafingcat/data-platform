# Industrial Timeseries Data Platform

> 산업 시계열 데이터를 수집부터 저장·쿼리까지, 실시간과 배치 양쪽으로 안정적으로 흐르게 만든다.

## 왜 이 프로젝트인가

산업 AI 회사의 데이터 인프라 엔지니어가 매일 마주하는 문제 — 공장 설비가 끊임없이 쏟아내는
시계열을 **유실 없이, 정합성을 지키며, 대용량으로 흐르게 만들고, 실시간과 배치 양쪽에서
쓸 수 있게 저장·서빙하는 일** — 을 미니어처로, 그러나 진짜 인프라 수준의 설계 결정으로
구현한 포트폴리오다. 기능 개수가 아니라 **데이터 정합성·스키마 설계·파이프라인 안정성·
운영(장애 대응)**의 깊이로 평가받는 것을 목표로 한다. 전체 설계 원칙과 절대 규칙은
[CLAUDE.md](CLAUDE.md) 참고.

## 핵심 하이라이트: 유실 0 보장을 어떻게 설계하고 증명했는가

수집(Modbus→Kafka)부터 실시간 적재(Spark→TimescaleDB), 배치 재처리(TimescaleDB→Parquet)까지
전 구간에서 **at-least-once 전달 + 멱등 적재(upsert / 파티션 덮어쓰기)**를 조합해 "두 번
보내도 결과가 같다"는 멱등성으로 유실·중복을 동시에 막는다. 추측이 아니라 **실제로 컨슈머를
강제 종료하고, DB를 일시 다운시키고, 브로커를 죽였다 살려서** 유실 0을 검증했다:

- **컨슈머 강제 종료**: `streaming-0`을 `kubectl delete pod`로 강제 삭제 → 5초 내 재생성,
  재시작 0회, 체크포인트 PVC 보존, 유실·중복 0 확인.
- **DB 일시 다운**: TimescaleDB를 82초간 내림 → 에러가 전파돼 컨슈머가 죽지만 k8s 재시작 +
  Spark 체크포인트 재개로 자동 복구.
- **브로커 일시 다운**: 검증 중 **PVC가 사실상 무용지물이던 실제 버그**(`KAFKA_LOG_DIRS`
  미설정으로 데이터가 컨테이너 휘발성 파일시스템에 적재되던 것)를 발견해 수정하고 재검증.
- **늦게 도착하는 데이터**: 합성 레코드로 `detect_late_arrivals`(30초 임계값) 탐지 로직을
  e2e 검증.

자세한 시나리오·수치·로그는 [`platform/docs/decisions.md`](platform/docs/decisions.md)
ADR-0013, 설계 근거는 [`platform/docs/architecture.md`](platform/docs/architecture.md)의
"유실 0 보장을 어떻게 설계했는가" 참고.

## 아키텍처

```mermaid
flowchart LR
    SIM[simulator<br/>Modbus TCP] --> COL[collector<br/>Java/Spring<br/>스키마 검증]
    COL -->|valid| KRAW[(Kafka<br/>readings.raw)]
    COL -->|invalid| KDLQ[(dead-letter)]
    KRAW --> SPARK[streaming<br/>Spark Structured Streaming]
    SPARK -->|upsert| TSDB[(TimescaleDB<br/>하이퍼테이블)]
    TSDB -->|일별 배치| BATCH[batch<br/>Polars+DuckDB]
    BATCH -->|Bronze/Silver/Gold| MINIO[(MinIO<br/>Parquet)]
    TSDB --> API[api<br/>FastAPI]
    MINIO -->|DuckDB httpfs| API
    API --> GRAF[Grafana]
    TSDB --> GRAF
    AF[Airflow] -.스케줄.-> BATCH
    PROM[Prometheus] --> GRAF
```

전체 다이어그램(운영/모니터링 포함), 단계별 설명, 시계열DB vs Lakehouse·실시간 vs 배치·
at-least-once vs exactly-once 트레이드오프, Python/Java 배치 이유는
[`platform/docs/architecture.md`](platform/docs/architecture.md)에 정리했다.

## 데이터 계약과 dead-letter

센서 데이터의 필드/타입/단위/타임스탬프 규약을 `platform/contracts`에 데이터 계약으로
못 박고, collector 입구에서 검증한다. 위반 레코드는 조용히 버리지 않고 `readings.dead-letter`
Kafka 토픽으로 격리하고 카운트한다. 모든 시계열은 UTC로 저장하며, **이벤트 시각**(설비가
값을 만든 시각)과 **수집 시각**(collector가 읽은 시각)을 분리해 저장해 지연/순서역전을
분석할 수 있게 한다. 자세한 스키마는 `platform/contracts`, 설계 근거는 `decisions.md`
ADR-0004/0005 참고.

## 시계열DB vs Lakehouse — 실측 벤치마크

| 벤치마크 | 내용 | 핵심 결과 |
|---|---|---|
| [S4: 쿼리 성능](platform/docs/benchmarks/s4_query_performance.md) | TimescaleDB 단독, 907만 건(7일치) | 연속집계가 다운샘플링 쿼리를 **~10.8배** 가속, 청크 pruning으로 범위 좁힐수록 빨라짐 |
| [S5: OLTP vs OLAP](platform/docs/benchmarks/s5_oltp_vs_olap.md) | TimescaleDB vs DuckDB/Parquet, 8일치 Silver | 이 규모에서는 TimescaleDB가 3개 쿼리(기간 집계/다운샘플링/최근값) 전부 우세 — 사전 예상과 다른 실측 결과, 이유 분석 포함 |

두 저장소를 같이 두는 이유: TimescaleDB는 실시간 수집·소량 최근값 조회에, Lakehouse(Parquet+
DuckDB)는 대규모 기간 집계·장기 보존에 강하다. 자세한 해석은 위 벤치마크 문서와
`architecture.md` 참고.

## 실행

```bash
cp platform/deploy/.env.example platform/deploy/.env   # 필요 시 값 수정
make up      # 전체 스택 기동 (TimescaleDB, Kafka, MinIO, MongoDB, simulator, collector, streaming, Airflow, API, Grafana, Prometheus, Pushgateway)
make ps      # 헬스체크 상태 확인
make test    # contracts/simulator/streaming/batch/api pytest 실행 (uv 필요, 일부는 스택이 떠 있어야 함)
make down    # 종료
```

Java collector만 따로 빌드/테스트: `cd platform/collector && ./gradlew build` (Java 17 필요).

Kubernetes 배포는 [`platform/deploy/k8s/README.md`](platform/deploy/k8s/README.md) 참고
(로컬 Docker Desktop 내장 k8s 기준, raw YAML + kustomize).

**참고**: `readings` 하이퍼테이블은 timescaledb 컨테이너 최초(빈 볼륨) 기동 시에만 자동
생성된다. 기존 볼륨이 있다면 `docker volume rm industrial-timeseries-platform_timescaledb-data`
로 초기화해야 마이그레이션이 적용된다.

GitHub Actions CI는 push/PR마다 TimescaleDB+Kafka를 띄운 상태에서 Python 테스트(pytest)와
Java 테스트(JUnit5+Testcontainers)를 각각 실행한다 — 범위와 한계(컨테이너 레벨 장애 주입
테스트는 CI에서 skip)는 `platform/docs/decisions.md` ADR-0014 참고.

## 운영 — 모니터링·데이터 품질·Kubernetes

- **모니터링**: collector/streaming은 Prometheus가 직접 pull로 스크레이프(수집 lag, 처리량,
  dead-letter 수). Airflow 배치/품질 잡처럼 실행 후 사라지는 작업은 Pushgateway에 push.
  Grafana가 TimescaleDB+Prometheus 양쪽을 데이터 소스로 파이프라인/설비 대시보드를 보여준다.
- **데이터 품질**: `data_quality_check` DAG(10분 주기)가 결측/이상치/지연 도착을 탐지해
  지표로 남긴다 — **탐지에 집중하고 자동 정정은 하지 않는다**(잘못된 자동 보정이 더 큰
  정합성 문제를 만들 수 있어서, ADR-0011).
- **Kubernetes**: 전체 스택을 Docker Desktop 내장 k8s에 raw YAML + kustomize로 배포.
  영속 데이터/정체성이 필요한 컴포넌트(TimescaleDB, Kafka, MongoDB, MinIO, streaming)는
  StatefulSet+PVC, 나머지는 Deployment. `streaming`은 컨슈머 그룹 리밸런스 대신 **Kafka
  파티션 정적 배정**(StatefulSet ordinal ↔ 파티션 번호)으로 수평 확장(3 replica)을 구현했다
  (ADR-0012).

## 현재 상태

- [x] S0. 부트스트랩 — 모노레포 구조, docker-compose 핵심 데이터 계층, Makefile
- [x] S1. 센서 시뮬레이터 + 데이터 계약 — Modbus TCP, 5 Asset/15 (asset,metric) 스트림, pydantic 데이터 계약
- [x] S2. 수집기 + 스키마 검증 + dead-letter — Java/Spring Boot, j2mod, Kafka(readings.raw/dead-letter)
- [x] S3. 실시간 적재 → TimescaleDB — Spark Structured Streaming, 업서트 멱등성, 강제 kill·재시작 복구 증명
- [x] S4. 합성 대량 데이터 + 쿼리 성능 측정 — 907만 건 백필, 연속집계(~10.8배), 인덱스 효과 EXPLAIN 분석
- [x] S5. Lakehouse 배치 경로 — Bronze/Silver/Gold Parquet(MinIO), Polars 정제, DuckDB 집계, OLTP vs OLAP 비교
- [x] S6. Airflow 오케스트레이션 — 일별 DAG, 자동 백필(catchup), 재시도, 멱등성 테스트, docker compose 통합
- [x] S7. 데이터 API + 대시보드 — FastAPI(키셋 페이지네이션, 자동 다운샘플링), Grafana 설비 시계열 대시보드
- [x] S8. 모니터링 + 데이터 품질 — Prometheus(collector/streaming pull, Airflow/품질잡 Pushgateway push),
      Grafana 파이프라인/품질 대시보드, 10분 주기 결측·이상치·지연 도착 탐지(자동 정정 없음)
- [x] S9. Kubernetes 배포 — Docker Desktop k8s, raw YAML + kustomize, 스테이트풀(StatefulSet+PVC) vs
      스테이트리스(Deployment) 구분, streaming 파티션 정적 배정 기반 수평 확장(3 replica).
      배포 중 발생한 실제 장애(Kafka 자기참조 DNS 교착, exec probe 타임아웃, kafka 비정상 종료로 인한
      체크포인트 불일치)와 `failOnDataLoss` 우회 없이 복구한 과정은 `platform/docs/decisions.md`
      ADR-0012 참고 — `platform/deploy/k8s/README.md`에 접근 방법 정리
- [x] S10. 장애 주입 + 복구 시나리오 — Docker Desktop k8s에서 4가지 장애를 실제로 일으키고
      유실 0/복구를 증명. **(1) 컨슈머 강제 종료**: `streaming-0` 강제 삭제 → 5초 내 재생성,
      재시작 0회, 체크포인트 PVC 보존, 유실·중복 0 확인. **(2) DB 일시 다운**: TimescaleDB를
      82초간 내림 → `psycopg2.OperationalError`가 `StreamingQueryException`으로 전파돼
      컨테이너가 죽지만, k8s 재시작 + Spark 체크포인트 재개로 자동 복구(재시도는 코드가 아닌
      k8s backoff에 위임 — 한계로 명시). **(3) 브로커 일시 다운**(정적 파티션 배정 구조상
      "리밸런스"는 해당 없어 범위를 좁힘): `kafka-0` 강제 재생성 검증 중 **PVC가 사실상
      무용지물이던 실제 버그**(`KAFKA_LOG_DIRS` 미설정 → 컨테이너 휘발성 파일시스템에 데이터
      적재)를 발견해 원인 추적 후 수정, 재검증으로 영속화 확인. **(4) 늦게 도착하는 데이터**:
      Modbus pull-polling 구조상 자연 재현이 어려워 합성 레코드로 탐지 로직을 e2e 검증
      (`detect_late_arrivals` 30초 임계값 정상 동작, Pushgateway 메트릭 노출 확인). 부가로
      `airflow-scheduler`의 별도 OOM 크래시루프 버그(LocalExecutor + catchup 백필 메모리
      경합)도 발견해 함께 수정. 전 과정은 `platform/docs/decisions.md` ADR-0013 참고.
- [x] S11. 마감 — 아키텍처/데이터 흐름 문서, S4·S5 벤치마크 요약(S5는 직접 실행해 실측,
      과정에서 발견한 버그 3개 수정), GitHub Actions CI(Python/Java 분리), README 완성,
      [`platform/docs/interview.md`](platform/docs/interview.md) 면접 대비 문서.
      `platform/docs/decisions.md` ADR-0014 참고.

## 구조

```
platform/
 ├─ simulator/        센서 데이터 생성기 (S1)
 ├─ collector/         수집기 + 스키마 검증 + dead-letter (S2)
 ├─ streaming/         Kafka 컨슈머, 실시간 적재 (S3)
 ├─ batch/             Lakehouse 배치 파이프라인 (S5)
 ├─ storage/           TimescaleDB/Parquet/MinIO 레이아웃
 ├─ orchestration/     Airflow DAGs (S6)
 ├─ api/               FastAPI 조회 API (S7)
 ├─ monitoring/        Prometheus/Grafana (S8)
 ├─ deploy/            docker-compose, Dockerfile, k8s
 ├─ contracts/         데이터 계약 패키지
 ├─ tests/             통합 테스트
 └─ docs/              decisions.md(ADR), architecture.md, interview.md, benchmarks/
```

설계 원칙과 절대 규칙은 [CLAUDE.md](CLAUDE.md), 모든 설계 결정(ADR)은
[`platform/docs/decisions.md`](platform/docs/decisions.md) 참고.
