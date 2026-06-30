# Architecture Decision Records (ADR)

각 결정은 날짜, 배경(context), 결정(decision), 트레이드오프(consequences)를 남긴다.
변경이 필요하면 기존 ADR을 수정하지 않고 새 ADR로 superseded 처리한다.

---

## ADR-0001: S0 docker-compose 범위는 핵심 데이터 계층만

- **날짜:** 2026-06-29
- **배경:** S0의 목표는 "헬스체크 가능한 빈 서비스들"이다. Airflow/Prometheus/Grafana를
  처음부터 띄우면 무거워지고, 아직 이 단계들에서 검증할 로직이 없다.
- **결정:** S0 compose에는 TimescaleDB, Kafka, MinIO, MongoDB만 포함한다.
  Airflow는 S6(오케스트레이션), Prometheus/Grafana는 S8(모니터링)에서 docker-compose.yml에
  서비스로 추가한다.
- **트레이드오프:** 매 단계마다 compose 파일을 갱신해야 하지만, 각 단계가 독립적으로
  "왜 이 서비스가 지금 필요한가"를 설명할 수 있게 된다(CLAUDE.md 3절 "한 번에 한 단계" 원칙과 부합).

## ADR-0002: MongoDB는 S0부터 포함 (선택 항목 조기 확정)

- **날짜:** 2026-06-29
- **배경:** CLAUDE.md 1절에서 MongoDB는 "(선택)"으로 표시되어 있다. 설비 메타데이터/이벤트
  저장에 쓰일 가능성이 높다.
- **결정:** 필요 시점(S1~S2)에 다시 판단하는 대신, S0부터 compose에 포함해 인프라를
  미리 확정한다.
- **트레이드오프:** 사용하지 않을 경우 불필요한 컨테이너가 떠 있게 되지만, 로컬 환경에서
  리소스 비용이 크지 않고, 이후 단계에서 인프라 추가로 인한 재검증 비용을 줄인다.

## ADR-0003: Kafka는 단일 브로커 KRaft 모드 (Zookeeper 미사용)

- **날짜:** 2026-06-29
- **배경:** 로컬 개발 환경에서 Zookeeper까지 별도로 띄우는 것은 S0 단계의 복잡도를
  불필요하게 높인다. Kafka 3.x부터 KRaft 모드가 production-ready로 간주된다.
- **결정:** `apache/kafka:3.8.0` 이미지를 KRaft 모드(단일 노드, broker+controller 역할 겸용)로
  구성한다.
- **트레이드오프:** 실제 운영 환경의 멀티 브로커 리밸런싱 시나리오(S10 장애 주입)를 그대로
  재현하기엔 단일 브로커라는 제약이 있다. 필요 시 S10에서 브로커 수를 늘려 재구성한다.

## ADR-0004: S1 시뮬레이터 노출 프로토콜은 Modbus TCP 단독

- **날짜:** 2026-06-29
- **배경:** CLAUDE.md 1절은 "Modbus TCP(pymodbus) + MQTT 중 하나 이상"을 요구한다.
  Modbus TCP는 PLC/SCADA 통신의 사실상 표준이며, 레지스터가 16비트 정수라서
  계측값을 표현할 때 ×10/×100 스케일링이 자연스럽게 필요해진다 — 절대 규칙 7(정밀도)을
  가장 직접적으로 보여줄 수 있는 선택. MQTT는 페이로드가 자유 형식(JSON 등)이라
  이 스케일링 문제를 인위적으로 끼워넣어야 한다.
- **결정:** S1은 Modbus TCP(pymodbus)만 구현한다. 시뮬레이터가 Modbus TCP 서버 역할을 하고,
  설비(Asset) 1대 = Modbus unit(slave) id 1개로 매핑한다. 수집기(S2)가 클라이언트로 polling.
  MQTT는 보류하며, 필요해지면 별도 ADR로 추가한다.
- **트레이드오프:** Modbus는 polling 모델이라 다중 구독자를 자연 지원하지 않지만, S2에서
  수집기 하나만 폴링하므로 문제 되지 않는다. 메시지 큐 기반 흐름(MQTT)이 주는 "이벤트 발생 즉시
  push"의 장점은 포기하지만, 이건 어차피 Kafka가 그 역할을 이어받는다.

- **샘플링 주기:** 설비당 1초(1Hz) 고정. 산업 센서의 일반적인 주기이며, S4(대용량 부하 테스트)의
  데이터 볼륨 가정과도 자연스럽게 맞는다.
- **Asset/Metric 구성:** 전력계×2(전압V·전류A·전력kW), 모터×2(rpm·온도°C·진동mm/s),
  컨베이어×1(속도m/s·부하%·온도°C). 총 5개 Asset, 3개 Asset 종류, 8개 Metric 정의,
  15개 (asset, metric) 시계열 스트림(각 Asset이 3개씩).
- **이상치/결측 비율:** 이상치 0.5%, 결측 1% — 산업 센서의 일반적인 노이즈 수준을 모사하고,
  이후 단계(S8 데이터 품질 체크)에서 검증할 재료가 되도록 한다.

## ADR-0005: S2 수집기는 Java + Spring Boot, 데이터 계약은 JSON 아티팩트로 공유

- **날짜:** 2026-06-29
- **배경:** 가상 채용공고가 Python+Java를 함께 요구한다. 지금까지(S0~S1) 전부 Python(contracts,
  simulator)이었고, CLAUDE.md ROADMAP도 S2를 "Java를 쓴다면 가장 자연스러운 자리(고성능 수집 +
  JPA 불필요한 단순 적재)"로 명시했다.
- **결정:** 수집기는 Java 17 + Spring Boot로 구현한다. Modbus TCP 클라이언트는 j2mod, Kafka
  프로듀서는 spring-kafka, 빌드는 Gradle Groovy DSL(CLAUDE.md 고정 스택).
- **데이터 계약 공유:** `contracts/src/contracts/schema/{metrics,assets}.json`을 유일한 원본으로
  못 박았다. Python의 `metrics.py`/`assets.py`를 하드코딩 dict 대신 이 JSON을 `importlib.resources`로
  로드하도록 리팩터링했고(S1 코드 변경, 동작은 동일 — 21개 기존 테스트로 회귀 확인), Java 수집기는
  Gradle `copyContractSchema` 태스크로 같은 파일을 빌드 시점에 `src/main/resources/contracts/`에
  복사해 Jackson으로 읽는다. 계약을 두 언어에서 손으로 따로 정의하면 드리프트가 생기므로,
  "한 곳만 고치면 둘 다 바뀐다"를 보장하는 게 목적.
- **트레이드오프:** JSON은 Avro/Protobuf 같은 강한 타입의 스키마 진화 도구보다 약하지만(스키마
  레지스트리도 CLAUDE.md 고정 스택에 없음), 지금 규모에서는 충분하고 두 언어 모두 표준 라이브러리
  수준으로 다루기 쉽다.
- **dead-letter 저장 위치:** Kafka의 별도 토픽(`readings.dead-letter`)만 사용한다. MongoDB는
  S0부터 띄워뒀지만, dead-letter를 영구 저장/조회하는 건 S8(모니터링·데이터 품질)의 범위로 미룬다 —
  지금 단계의 핵심은 "버리지 않고 격리 + 카운트"이고 Kafka 토픽 자체가 그 격리 저장소 역할을 한다.

## 운영 노트: uv 빌드 캐시와 로컬 path 의존성

`uv sync`는 워크스페이스 멤버(contracts, simulator)를 **non-editable**로 설치한다(한글이 포함된
사용자 경로에서 editable install의 `.pth` 파일을 Python `site` 모듈이 cp949로 잘못 디코딩해
venv가 깨지는 환경 문제 때문 — ADR로 기록할 만한 변경은 아니지만 반복적으로 부딪혀서 남긴다).
부작용: non-editable 설치는 매번 wheel을 새로 빌드/캐싱하는데, `rm -rf .venv && uv sync`만으로는
**uv의 전역 빌드 캐시가 갱신되지 않아 소스 수정이 무시되는 경우가 있었다**(예: contracts 소스를
고쳤는데 설치된 패키지는 옛 코드를 그대로 담고 있었음). 안전한 갱신 절차:

```bash
uv cache clean platform-contracts   # 또는 platform-simulator
rm -rf .venv
uv sync --all-packages --no-editable
```

## 운영 노트: 이 머신의 Docker Desktop에서 Testcontainers(Java) 동작 안 함

`collector`의 `ModbusPollerIntegrationTest`(Testcontainers로 실제 Kafka 브로커를 띄우는 테스트)가
이 Windows 머신에서는 Docker 환경을 찾지 못해 즉시 실패한다. 원인은 docker-java(Testcontainers가
내부적으로 쓰는 Docker API 클라이언트)가 Windows named pipe(`\\.\pipe\docker_engine`)로 보낸
요청에 Docker Desktop 4.74가 빈 `Info` 객체(필드 전부 공백/0)를 HTTP 400으로 응답하는 것 —
`docker info`(Go 클라이언트)나 `docker compose`는 같은 머신에서 완전히 정상 동작하므로, Docker
자체의 문제가 아니라 **docker-java 클라이언트와 이 Docker Desktop 버전의 named-pipe 프로토콜
호환성 문제**다. `DOCKER_HOST`를 활성 컨텍스트의 파이프(`npipe:////./pipe/dockerDesktopLinuxEngine`)로
바꿔봐도 동일하게 실패해, Gradle 테스트 워커까지 환경변수가 전달되는지와 무관한 문제로 보인다.
Linux 기반 CI(GitHub Actions)에서는 재현되지 않을 것으로 예상한다(표준 Unix 소켓 경로를 쓰므로).

**대응:** `ModbusPollerIntegrationTest`는 `@Testcontainers`/`@Container`의 자동 생명주기 대신
`@BeforeAll`에서 `DockerClientFactory.instance().isDockerAvailable()`로 먼저 확인하고,
Docker를 못 찾으면 `Assumptions.assumeTrue(false, ...)`로 **테스트를 skip 처리**한다(빌드를
막지 않음, CLAUDE.md "테스트가 녹색이어야 한다" 규칙을 이 환경에서도 지킬 수 있게). 실제 검증은
`docker compose up -d kafka`로 띄운 진짜 브로커에 대해 `ManualVerificationAgainstComposeKafkaTest`
(기본 `@Disabled`)를 한 번 수동으로 켜서 통과 확인했다 — ModbusPoller 로직 자체는 정상.

## ADR-0006: S3 실시간 적재는 Spark Structured Streaming + JDBC upsert

- **날짜:** 2026-06-29
- **배경:** CLAUDE.md 1절이 실시간 처리로 "Spark Structured Streaming(또는 Flink)"를 열어뒀고,
  3절은 사용자가 Kafka/Spark/Airflow를 접해본 적 있다고 명시한다.
- **결정:** Flink 대신 Spark Structured Streaming을 쓴다. 로컬 `local[*]` 모드로 별도
  클러스터 없이 컨테이너 하나로 돌리고, `readings.raw` 토픽을 읽어 `foreachBatch`로
  TimescaleDB에 적재한다. Spark의 JDBC writer는 upsert를 지원하지 않으므로,
  `foreachPartition` 안에서 psycopg2로 `INSERT ... ON CONFLICT (event_time, asset_id, metric)
  DO UPDATE`를 직접 실행한다(파티션 단위로 분산 — 드라이버로 전체 배치를 collect하지 않음,
  절대 규칙 6 대용량 가정).
- **업서트 키와 충돌 정책:** `(event_time, asset_id, metric)` UNIQUE. 충돌 시 `value`/`unit`/
  `quality`는 최신 값으로 갱신하지만 **`ingest_time`은 갱신하지 않는다** — 같은 레코드가
  재처리(at-least-once 재전달)돼도 "최초 수집 시각"이 보존되어야 지연 분석(나중 단계)이
  의미를 가진다.
- **오프셋 커밋 시점:** Spark는 Kafka 컨슈머 그룹 커밋이 아니라 체크포인트 디렉터리에 오프셋을
  저장한다. 이 커밋은 **`foreachBatch`가 성공적으로 반환된 뒤**(= TimescaleDB 쓰기가 끝난 뒤)
  일어난다. 그래서: 쓰기 중간에 프로세스가 죽으면 체크포인트가 갱신되지 않은 상태로 남고,
  재시작 시 Spark가 같은 오프셋 구간을 다시 읽어 같은 배치를 재처리한다 — 멱등 업서트라
  중복 없이 안전하게 끝난다(유실 0 + 멱등의 핵심 메커니즘). 반대로 "쓰기 전에 커밋"하는
  설계였다면, 커밋 후 쓰기 실패 시 그 구간은 영구히 유실된다 — 그래서 순서를 반드시
  "쓰기 → 커밋"으로 둔다.
- **청크/압축 정책:** `platform/storage/sql/001_create_readings_hypertable.sql`에 구현·문서화.
  청크 1일, 7일 지난 청크부터 압축(segmentby=asset_id,metric).
- **트레이드오프:** Flink의 분산 스냅샷이 더 정교한 정확성 보장을 주지만, 이 프로젝트 규모에서는
  Spark의 micro-batch + 체크포인트 모델이 "오프셋 커밋 시점"을 면접에서 설명하기 더 쉽고,
  로컬 운영 비용도 더 낮다.

## ADR-0007: S4 백필은 COPY 직접 적재, 벤치마크 규모는 디스크 제약으로 7일치(~907만 건)

- **날짜:** 2026-06-29
- **배경:** 대량 과거 데이터를 "실시간인 척" Kafka/Spark 경로로 흘려보내는 건 느리고 의미가
  없다(S3에서 이미 그 경로의 정합성은 증명했다). 벌크 백필은 실시간 경로와 분리된 별도
  도구가 정석이다.
- **결정:** `platform/storage/src/storage/backfill.py`가 numpy로 값을 벡터화 생성하고
  `COPY ... FROM STDIN`으로 TimescaleDB에 직접 적재한다(초당 ~5~12만 행). ingest_time은
  event_time과 동일하게 둔다 — 실제 수집 과정을 안 거쳤으므로 "수집 지연" 개념 자체가 없다.
- **장애와 규모 축소:** 원래 30일(~3,890만 건)을 목표로 했으나, 약 2,000만 건 적재 중
  호스트 디스크(C:) 여유 공간이 7.4GB까지 줄어든 상태에서 Docker Desktop의 백엔드(WSL2 VM)가
  응답을 멈추는 장애가 발생했다(`docker info`가 named pipe를 찾지 못함). 이번 세션 동안
  반복한 Docker 이미지 빌드가 쌓아둔 빌드 캐시(~18GB)를 정리해 컨테이너 내부 공간은
  회수했지만, WSL2의 .vhdx 가상 디스크는 한 번 커지면 자동으로 줄지 않아 호스트 여유 공간은
  그대로였다. 그래서 백필 규모를 7일(~907만 건)로 낮췄다 — "수백만 건" 요구는 충분히
  만족하고, 디스크 여유분 안에서 안전하게 끝난다.
- **대표 쿼리 3종:** (1) 특정 설비 기간 집계 — 청크 프루닝 효과, (2) 1초→1분 다운샘플링 —
  연속집계 적용 전/후, (3) 설비별 최근값 — 인덱스 적용 전/후. 측정 결과와 해석은
  `docs/benchmarks/s4_query_performance.md`.
- **핵심 결과:** 연속집계가 압도적으로 효과적이었다(~10.8배, 181ms→17ms). 인덱스는 이
  데이터셋(15개 스트림이 전부 같은 주기로 동시에 끝남)에서는 지연 차이가 거의 없었지만,
  `EXPLAIN ANALYZE`로는 "Filter로 버려지는 행 수"가 0으로 줄어드는 게 명확히 보인다 —
  스트림 수가 늘어날수록 인덱스 없이는 이 비용이 선형으로 늘어난다는 게 핵심 해석.

## ADR-0008: S5 Lakehouse 배치 경로 설계

- **날짜:** 2026-06-30
- **배경:** S5의 목표는 TimescaleDB 실시간 경로와 병렬로, 원천 시계열을 Parquet Lakehouse에
  저장·정제·집계하는 배치 경로를 구축하는 것이다. OLTP와 OLAP을 분리해 각 저장소의 강점이
  어디에 있는지 실측으로 보여주는 게 핵심 서사다.

- **결정 1 — Bronze 소스: TimescaleDB에서 배치 읽기**
  - 후보: (a) TimescaleDB SELECT, (b) Kafka readings.raw 재소비.
  - (a) 선택. 실시간 경로(Kafka→Spark→TSDB)와 배치 경로(TSDB→Parquet)가 명확히 분리돼
    "실시간 vs 배치 두 경로를 왜 둬야 하는가" 서사가 깔끔하다. Kafka 보존 기간 관리라는
    추가 복잡도도 없앤다.

- **결정 2 — Parquet 파티셔닝: 날짜 단위**
  - `bronze/year=YYYY/month=MM/day=DD/readings.parquet`
  - 재처리 단위가 "하루"로 명확하다. 같은 날짜를 재실행하면 동일 S3 키에 덮어써서
    멱등성을 보장한다(파티션 덮어쓰기 전략). DuckDB가 파일 경로를 직접 지정하면
    날짜 기반 필터링도 된다.
  - 날짜+asset_id 이중 파티션도 고려했으나, 설비가 5대뿐인 현재 규모에서는 파일 수가
    5배 늘어나는 비용만 있고 이득이 크지 않다. 설비가 수천 대 이상이면 재검토한다.

- **결정 3 — Silver 정제: Polars IQR 이상치 + 수집 지연**
  - `ingest_lag_s`: 수집 지연(초). 실시간 경로에서 얼마나 빨리 들어왔는지 분석 가능.
  - `is_outlier`: 스트림별 IQR × 1.5 규칙. 자동 정정은 하지 않고(CLAUDE.md 절대 규칙
    8: "탐지에 집중, 자동 정정은 신중히") 플래그만 붙인다. Gold 집계 및 API 레이어에서
    선택적으로 필터링할 수 있다.

- **결정 4 — Gold 집계: DuckDB httpfs로 MinIO 직접 쿼리**
  - 파일을 로컬에 내려받지 않고 DuckDB가 S3(MinIO) URL을 직접 읽는다.
    이것이 Lakehouse의 핵심 가치("스토리지와 컴퓨트 분리")를 보여주는 패턴이다.
  - DuckDB SECRET(S3 타입)으로 MinIO 엔드포인트를 설정한다.

- **비교 설계 (compare.py):**
  - Q1(기간 집계 3일), Q2(1분 다운샘플링), Q3(최근값 15 스트림)을 OLTP vs OLAP 양쪽에서 측정.
  - 결과를 `docs/benchmarks/s5_oltp_vs_olap.md`에 자동 저장.
  - 예상 패턴: Q3(최근값)는 TimescaleDB 우세(인덱스), Q1/Q2(집계)는 DuckDB 경쟁력.
    continuous aggregate가 있으면 Q2도 TimescaleDB가 유리할 수 있음.

- **트레이드오프:**
  - Parquet Lakehouse는 쓰기 비용이 더 높다(전체 파티션을 다시 써야 함).
  - TimescaleDB는 실시간 수집·소량 최근값 조회에 최적화; DuckDB/Parquet은 대규모
    기간 집계·장기 보존·비용 절감에 최적화.
  - 두 경로를 같이 운영하면 복잡도가 올라가지만, 실제 데이터 인프라에서 OLTP+OLAP
    이중 경로(Lambda/Kappa 아키텍처)는 대용량 시계열에서 흔한 선택이다.

## ADR-0009: S6 Airflow 오케스트레이션 설계

- **날짜:** 2026-06-30
- **배경:** S5 배치 파이프라인(Bronze/Silver/Gold)을 수동으로 실행하면 스케줄 관리·실패
  재시도·백필이 불가능하다. Airflow로 오케스트레이션해 절대 규칙 5(배치 멱등·관측 가능)를
  충족시킨다.

- **결정 1 — Executor: LocalExecutor**
  - 후보: LocalExecutor, CeleryExecutor, KubernetesExecutor.
  - LocalExecutor 선택. 로컬 단일 컨테이너(scheduler)에서 서브프로세스로 태스크를 실행한다.
    Celery는 Redis/RabbitMQ 브로커가 필요해 복잡도가 크게 올라가고, K8s는 S9까지 보류.
    이 프로젝트 규모(일별 1 DAG, 3 태스크)에서 LocalExecutor로 충분하다.

- **결정 2 — Airflow 메타데이터 DB: TimescaleDB의 `airflow` 데이터베이스**
  - 기존 TimescaleDB PostgreSQL 인스턴스 안에 `airflow` 데이터베이스를 추가 생성한다.
  - 별도 PostgreSQL 컨테이너를 피해 인프라를 단순하게 유지한다.
  - airflow-init 컨테이너가 최초 기동 시 DB가 없으면 생성하고 `airflow db migrate`를 실행한다.
    이미 있으면 마이그레이션만 실행(멱등하다).

- **결정 3 — catchup=True + max_active_runs=4**
  - `catchup=True`: start_date 이후 아직 실행되지 않은 날짜를 자동 백필한다.
    S4 데이터(7일치)가 있는 상태에서 Airflow를 처음 기동하면 7개 DAG run이 자동 생성된다.
  - `max_active_runs=4`: 백필 시 4일치를 병렬 처리한다. Bronze/Silver는 날짜별로 독립적이고
    Gold만 전체 Silver를 읽어 재집계(순서 무관)하므로 병렬 처리에 안전하다.

- **결정 4 — Gold는 전체 Silver 재집계 (증분 아님)**
  - 매 실행마다 전체 Silver 파일을 읽어 Gold를 재계산하고 덮어쓴다.
  - 증분 집계(당일치만 더하기)는 상태 관리가 복잡하고 재처리 시 중복 위험이 있다.
    DuckDB는 7일치 Silver도 수초 내 집계하므로 현재 규모에서 재집계 비용은 낮다.
  - 이 방식이 Gold의 멱등성을 가장 단순하게 보장한다.

- **관측 가능성:**
  - 각 태스크 함수가 처리 행 수·소요 시간을 `log.info`로 기록한다.
  - `ti.xcom_push(key='row_count', value=n)` 로 태스크 인스턴스 메타데이터에 저장해
    Airflow UI에서 XCom 탭으로 조회할 수 있다.
  - Prometheus 메트릭 연동은 S8(모니터링)에서 추가한다.

- **트레이드오프:**
  - LocalExecutor는 스케줄러와 태스크가 같은 컨테이너에서 실행돼 리소스 경쟁이 생길 수 있다.
    태스크가 많아지면 CeleryExecutor로 전환하고 워커를 분리한다(S9에서 k8s KubernetesExecutor
    고려).
  - DAG 이미지에 polars/duckdb/pyarrow/boto3 의존성이 포함돼 이미지가 크다(~1.5GB 예상).
    실제 운영에서는 분리된 Worker 이미지를 만들거나 KubernetesExecutor로 태스크별 이미지를
    지정하는 게 낫다.

## 미결 항목 (다음 단계에서 결정 필요)

- **S1 (해결됨):** 샘플링 주기 1초, Asset/Metric 구성, 이상치/결측 비율 — ADR-0004에 기록.
- **S2 (해결됨):** 수집기 언어(Java), 계약 공유 방식(JSON) — 위 ADR-0005에 기록.
- **S3 (해결됨):** 스트리밍 엔진(Spark), 업서트 키/정책, 청크/압축 정책 — 위 ADR-0006에 기록.
- **S4 (해결됨):** 백필 방식, 벤치마크 규모/쿼리 — 위 ADR-0007에 기록.
- **S5 (해결됨):** Bronze 소스, 파티셔닝, Silver 정제, Gold 집계 엔진 — 위 ADR-0008에 기록.
- **S6 (해결됨):** Executor 선택, 메타데이터 DB, Gold 재집계 전략, 관측 가능성 — 위 ADR-0009에 기록.
