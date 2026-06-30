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

- **S11에서 실제로 실행한 결과 (2026-06-30):** `compare.py`는 S5 완료 시점엔 작성만 되고
  실행된 적이 없었다 — S11 마감 작업 중 "측정으로 증명" 원칙에 따라 실제로 돌려봤다.
  실행 과정에서 발견·수정한 버그 2개:
  1. `LOAD httpfs`만 호출하면 확장 캐시가 없는 환경에서 실패한다. `_aggregate_gold`에서 이미
     같은 원인으로 한 번 고쳤던 버그(위 "부록: S8 검증 중 발견·수정한 S5 회귀 버그" 참고)가
     `compare.py`에는 반영이 안 돼 있었다 — `INSTALL httpfs`를 `LOAD` 전에 추가.
  2. DuckDB가 타임존 인식 날짜 함수(`DATE_TRUNC` 등)를 쓰려면 `pytz`가 필요한데
     `batch/pyproject.toml`에 선언돼 있지 않았다 — 의존성으로 추가.
  3. (버그는 아니지만 발견한 깨지기 쉬운 코드) 출력 경로를 `Path(__file__).parents[3]`으로
     계산했는데, 이게 editable 설치 시(`platform/batch/src/batch/compare.py`)와 비-editable
     설치 시(`.venv/Lib/site-packages/batch/compare.py`)에 디렉터리 깊이가 달라 비-editable
     환경에서 `.venv/docs/...`라는 엉뚱한 위치에 저장됐다 — `Path.cwd()` 기준으로 바꿔
     모듈 docstring이 이미 명시하는 실행 관례("cd platform 후 실행")에 맞췄다.

  실측 결과(8일치 Silver, 9.4M행 기준): **Q1/Q2/Q3 전부 TimescaleDB가 이겼다** —
  설계 당시 예상("Q1/Q2는 DuckDB 경쟁력")과 다르다. 이 규모에서는 TimescaleDB의 청크
  pruning+인덱스가 이미 충분히 빨라 DuckDB의 파일 오픈/파싱 오버헤드를 못 이긴 것으로
  해석한다 — 데이터가 수개월 분량으로 늘어나면 역전될 가능성이 있는 가설로 남겨둔다.
  전체 표와 해석은 `docs/benchmarks/s5_oltp_vs_olap.md` 참고.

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

## ADR-0010: S7 데이터 API + 대시보드 설계

- **날짜:** 2026-06-30
- **배경:** 시계열 조회 API(설비별/기간별/집계)와 시각화 대시보드가 필요하다. S2에서 이미
  Java/Spring Boot를 수집기에 썼으므로(ADR-0005), 이번 API의 언어를 먼저 정해야 한다.

- **결정 1 — API는 FastAPI(Python), Spring Boot 아님**
  - CLAUDE.md 지침: "S2 수집기를 Python으로 했다면 API를 Java/Spring으로" — S2가 이미 Java였으므로
    조건이 반대로 충족되어 있어, 이 단계는 자연스럽게 FastAPI(Python)로 간다.
  - Python+Java 균형은 S2(수집)에서 이미 잡혔다: 고성능·단순 적재(Java) vs 조회·집계 API(Python)로
    "각 언어를 어디에 왜 썼는지"가 더 명확한 서사가 된다 — Java를 양쪽에 다 쓰면 그 구분이 흐려진다.
  - FastAPI는 pydantic으로 contracts 패키지(ASSETS/METRIC_REGISTRY)를 그대로 재사용할 수 있어
    스키마 드리프트 위험이 없다.

- **결정 2 — 페이지네이션은 OFFSET 대신 keyset(cursor) 방식**
  - OFFSET은 뒤쪽 페이지일수록 앞의 모든 행을 스캔해야 한다 — 절대 규칙 6(대용량 가정)에 위배.
  - 대신 `event_time`을 키로 쓴다: 응답의 `next_cursor`는 마지막으로 받은 행의 event_time이고,
    다음 페이지는 `event_time > cursor`로 구한다. `(asset_id, metric, event_time)` 인덱스를
    그대로 시킹(seek)하므로 페이지 번호와 무관하게 비용이 일정하다.
  - 구간의 시작(`start`)은 포함, `cursor`는 "이미 받은 마지막 행"이라 제외해야 한다 — 이 둘을
    구분하지 않고 똑같이 `>`로 처리했다가 첫 페이지의 첫 행이 누락되는 버그가 났고, 테스트로
    잡았다(`fetch_readings_page`).

- **결정 3 — 큰 기간 조회는 "nice interval" 목록에서 버킷 폭을 자동 선택**
  - 클라이언트가 버킷 폭을 직접 계산하게 하면 API 사용이 번거롭고, 응답 크기 제어 책임이
    클라이언트로 넘어간다. 대신 `max_points`(응답에 담길 최대 점 개수)만 받고, 서버가
    1·5·10·30·60·300·600·900·1800·3600·21600·43200·86400·604800초 같은 "사람이 이해하기 쉬운"
    고정 간격 목록에서, 버킷 개수가 `max_points`를 넘지 않는 가장 촘촘한 간격을 고른다.
  - TimescaleDB `time_bucket()`의 간격 인자는 이 고정 목록에서만 나오므로(사용자가 임의 문자열을
    주입할 수 없음) f-string으로 안전하게 꽂아넣을 수 있다 — SQL 인젝션 표면이 없다.
  - `max_points`에 `ge=10` 하한을 둔 이유: 너무 작은 값은 버킷 1~2개로 뭉개져 추세를 보여주지
    못하는 무의미한 응답이 되기 쉽다. 실제로 테스트에서 `max_points=2`로 의도된 동작(버킷 2개)을
    검증하려다 이 하한 때문에 422가 났는데, 하한을 낮추지 않고 테스트 쪽 구간을 넓혀 같은 버킷
    폭이 나오게 고쳤다 — API의 하한 자체는 합리적인 설계라고 판단했기 때문이다.

- **결정 4 — DB 연결은 요청마다 새로 열지 않고 커넥션 풀(ThreadedConnectionPool)을 lifespan으로 관리**
  - FastAPI의 `lifespan`에서 풀을 만들고 종료 시 닫는다. 요청마다 TCP 연결을 새로 맺는 비용을
    없애고, 동시 요청 수가 늘어도 DB 커넥션 수를 예측 가능한 범위로 제한한다.

- **결정 5 — 대시보드는 Grafana, S8 모니터링과 같은 인스턴스를 미리 띄움**
  - 사용자가 Grafana를 명시적으로 선택(Streamlit 대안 대신). S8(Prometheus 파이프라인 메트릭)도
    같은 Grafana에 대시보드를 추가할 계획이므로, 인스턴스를 S7에서 먼저 띄우고 S8에서 확장한다.
  - 데이터소스 YAML에 `uid: TimescaleDB`를 명시해야 한다 — 비워두면 Grafana가 매 기동마다 임의의
    uid를 자동 생성해, 대시보드 JSON에 하드코딩된 datasource 참조(`"uid": "TimescaleDB"`)가
    깨진다. 프로비저닝 코드에서 datasource와 대시보드가 같은 uid로 서로를 참조하려면 양쪽 다
    고정값이 필요하다.

- **트레이드오프:**
  - keyset pagination은 OFFSET 대비 "N번째 페이지로 점프"가 안 된다(항상 순차적으로만 다음
    페이지를 구할 수 있음). 시계열을 처음부터 끝까지 순서대로 훑는 이 API의 사용 패턴(긴 구간을
    유실 없이 전부 받기)에는 점프보다 순차 탐색이 맞아, 이 제약을 받아들였다.
  - "nice interval" 목록은 유한하므로 `max_points`를 정확히 맞추지 못하고 그보다 적은 점만
    반환할 수 있다(예: 정확히 500개를 요청해도 480개만 나올 수 있음). 응답 크기 상한을 지키는
    것이 목적이므로 더 적게 반환하는 쪽은 안전하다 — 더 많이 반환하는 실수보다 낫다.

## ADR-0011: S8 모니터링(Prometheus/Grafana) + 데이터 품질 체크 설계

- **날짜:** 2026-06-30
- **배경:** 절대 규칙 5(배치는 멱등·관측 가능해야 한다)와 2(스키마 위반은 격리·카운트)를
  운영 단계로 확장한다. 수집 lag·처리량·dead-letter 누적·배치 성공률·컨슈머 오프셋 지연을
  Prometheus/Grafana로 보고, 결측/이상치/지연 도착을 정기적으로 탐지해 알리는 잡을 추가한다.

- **결정 1 — 메트릭 노출은 pull과 push를 프로세스 생명주기로 가른다**
  - collector(Java/Spring)와 streaming(Spark 드라이버)은 상시 실행되는 프로세스라 자기 안에
    `/actuator/prometheus`·`/metrics`를 띄우고 Prometheus가 주기적으로 끌어간다(pull).
  - Airflow 태스크(lakehouse_daily)와 새로 추가한 data_quality_check DAG 태스크는 실행되고
    끝나는 프로세스라 끌어갈 대상이 없다 — 끝나기 직전에 Pushgateway로 값을 밀어넣고,
    Prometheus는 다른 pull 대상과 똑같이 Pushgateway 하나만 스크레이프한다
    (`platform/batch/src/batch/metrics.py`).
  - Pushgateway 스크레이프 job에는 `honor_labels: true`가 필수다 — 없으면 Prometheus가
    스크레이프 시 job/instance 라벨을 "pushgateway"로 덮어써서, 클라이언트가 push할 때 지정한
    job(lakehouse_daily/data_quality_check)·task_id 라벨이 사라진다.
  - Pushgateway는 같은 job/grouping_key로 다시 push하면 이전 값을 "누적"하지 않고 PUT으로
    완전히 치환한다 — 그래서 (a) 실행 횟수를 누적하는 Counter는 push하지 않고 매번 "가장 최근
    실행 결과"를 Gauge로 push하며, (b) 한 태스크가 보고할 메트릭은 반드시 한 번의 호출에 모아서
    보낸다(따로 두 번 push하면 두 번째가 첫 번째 결과를 지워버린다). `batch_task_success`처럼
    0/1 Gauge로 남기고, 성공률은 Prometheus 쪽에서 `avg_over_time(batch_task_success[24h])`로
    누적 계산한다.

- **결정 2 — Spark의 분산 콜백에서 메트릭을 올릴 땐 Accumulator로 드라이버까지 가져온다**
  - `foreachBatch` 안의 `foreachPartition` 콜백은 (로컬 모드에서도) 별도 Python worker
    프로세스에서 실행돼 드라이버가 띄운 `prometheus_client` 레지스트리와 메모리를 공유하지
    않는다. worker 안에서 직접 `Counter.inc()`를 해도 `/metrics`에는 절대 반영되지 않는다.
  - `spark.sparkContext.accumulator(0)`로 worker에서의 행 수 증가를 드라이버로 안전하게
    합산하고, 실제 `BATCH_ROWS`/`BATCH_DURATION` 갱신은 드라이버 콜백인 `foreach_batch`
    안에서만 수행한다(`platform/streaming/src/streaming/kafka_to_timescaledb.py`).

- **결정 3 — Kafka "컨슈머 오프셋 지연"은 Spark 체크포인트 구조에 맞춰 다시 정의한다**
  - ADR-0006에서 이 스트리밍 잡은 Kafka 컨슈머 그룹 커밋이 아니라 Spark 체크포인트로 오프셋을
    관리하기로 했다 — 그래서 Kafka 본연의 컨슈머 그룹 lag 개념을 그대로 읽어올 수 없다.
  - 대신 `StreamingQueryListener.onQueryProgress`가 보고하는 `endOffset`(이 배치가 처리한
    마지막 오프셋)을 `kafka-python`으로 조회한 브로커의 최신 오프셋과 비교해 같은 의미의
    지연(`streaming_consumer_lag_messages`)을 계산한다.

- **결정 4 — 처리량(TPS)은 별도 메트릭으로 만들지 않고 기존 Counter에서 PromQL로 유도한다**
  - collector의 `collector_readings_total`, streaming의 `streaming_batch_rows_total`은 이미
    누적 Counter다. `rate(...[1m])`로 처리량을 그때그때 구하면 되므로, 별도의 게이지/타이머를
    중복으로 들고 다닐 필요가 없다 — Prometheus의 표준적인 사용법을 그대로 따른다.

- **결정 5 — 데이터 품질 판정 로직은 한 곳(`batch/quality.py`)에만 둔다**
  - S5 Silver 배치가 이미 IQR 1.5x 이상치 플래그를 계산하고 있었다. S8 운영 품질 체크가 같은
    통계 방식을 별도로 재구현하면 "이상치"의 정의가 파이프라인 구간마다 달라질 위험이 있어,
    `flag_outliers`/`detect_missing_gaps`/`detect_late_arrivals`를 `batch/quality.py`로
    추출해 Silver와 `data_quality_check` DAG가 같은 함수를 공유한다.
  - 임계값(결측 > 3초 — 1초 샘플링 주기의 3배, 지연 도착 > 30초)은 사용자가 직접 정한 값이다.

- **결정 6 — 데이터 품질 체크는 탐지·기록까지만 하고 자동 정정하지 않는다**
  - Reading은 불변이어야 감사 가능성(audit trail)이 유지된다 — 파이프라인이 "이상하다"고 판단한
    값을 조용히 고치거나 지우면, 나중에 그 판단이 틀렸을 때(예: 진짜 설비 이상으로 일어난 극단값)
    원본을 복구할 방법이 없다.
  - "이상치"와 "설비 고장"은 통계적으로 구분이 안 된다 — IQR 펜스를 벗어났다는 사실만으로
    자동 정정하면, 실제 장애 신호를 데이터에서 지워버릴 위험이 더 크다. 판단은 운영자가
    설비 상태를 보고 내려야 하므로, 이 잡의 책임은 로그(`[data-quality]`)와 웹훅 알림
    (`QUALITY_ALERT_WEBHOOK_URL`), Pushgateway 메트릭(`quality_check_gaps_total` 등)까지다.

- **트레이드오프:**
  - `avg_over_time(batch_task_success[...])` 기반 성공률은 "실행 횟수 대비 성공 비율"이 아니라
    "그 값이 유지된 시간 비율"이다. 배치 주기(일 1회)가 균일하면 둘이 거의 같지만, 재시도가
    잦아져 짧은 시간에 여러 번 실행되면 실제 성공률과 어긋날 수 있다 — Pushgateway가 실행
    횟수를 누적시켜주지 않는 한계를 받아들인 절충이다.
  - data_quality_check는 10분마다 최근 30분을 다시 훑는다(겹치는 점검 구간) — 같은 결측/지연
    구간을 여러 번 알릴 수 있다. 알림 중복 제거(dedup)는 범위 밖으로 뒀다: 평가 목적상
    "탐지가 누락 없이 동작하는가"가 "알림이 깔끔한가"보다 우선이기 때문이다.
  - 웹훅 URL을 비워두면 로그 알림만 나간다 — 로컬 docker compose 환경에서 실제 webhook
    엔드포인트(Slack 등)를 항상 띄워둘 필요가 없게 하기 위한 의도적 기본값이다.

## ADR-0012: S9 Kubernetes 배포 설계

- **날짜:** 2026-06-30
- **배경:** 절대 규칙 4·5·6(멱등성, 관측 가능성, 대용량 전제)을 docker-compose 단일 호스트를
  넘어 "수평 확장이 실제로 가능한 배포 단위"로 증명한다. 전체 스택을 Kubernetes로 옮기고,
  컨슈머(streaming)의 수평 확장을 흉내가 아니라 실제로 동작하게 만든다.

- **결정 1 — 로컬 클러스터는 Docker Desktop 내장 k8s (kind/minikube 대신)**
  - 이미 Docker Desktop으로 docker-compose 스택을 운용 중이라 별도 VM/바이너리 설치 없이
    "Kubernetes 사용" 토글만으로 클러스터가 뜬다. kind/minikube가 주는 이점(여러 노드 시뮬레이션,
    CI에서의 재현성)은 이 단계의 목표(단일 로컬 클러스터에서 배포 전략 증명)에는 필요하지 않다.

- **결정 2 — 매니페스트는 raw YAML + kustomize (Helm 대신)**
  - 이 환경에 Helm이 설치돼 있지 않고, 차트 템플릿 문법(`{{ .Values... }}`) 한 겹 없이 순수
    YAML을 그대로 두는 편이 "이 설정값이 왜 이런지"를 면접에서 직접 가리키며 설명하기 쉽다.
    `kubectl kustomize`는 k8s 1.14+ 내장 기능이라 추가 설치도 없다.
  - `kustomization.yaml`의 `configMapGenerator`가 `monitoring/`, `storage/sql/` 원본 파일을
    그대로 읽어 ConfigMap을 만든다 — docker-compose의 bind mount와 같은 "원본은 한 곳에만"
    원칙을 유지한다(`platform/deploy/k8s/base/kustomization.yaml`).

- **결정 3 — Airflow DAG는 이미지에 굽는다 (ConfigMap/bind mount 대신)**
  - k8s ConfigMap은 1MiB 제한이 있고, 여러 DAG 파일을 개별 key로 등록하면 코드 변경마다
    `kubectl apply`로 ConfigMap을 갱신해야 한다. 배포 단위(이미지)에 DAG를 포함시켜
    "이미지 = 배포 가능한 한 단위"라는 k8s의 기본 전제를 그대로 따른다. DAG를 바꾸려면
    이미지를 다시 빌드하는 게 맞다 — 운영 코드를 별도 채널(ConfigMap)로 슬쩍 바꿔치기할 수
    있게 두지 않는다(=변경 이력이 이미지 태그/git에 남는다).

- **결정 4 — streaming 수평 확장은 "Kafka 파티션 증가 + 정적 partition assign + StatefulSet
  정체성"의 조합으로 다시 설계한다**
  - Spark Structured Streaming은 Kafka 컨슈머 그룹 리밸런스에 참여하지 않고 체크포인트로
    오프셋을 관리한다(ADR-0006) — 그래서 `Deployment + replicas: 3`을 그냥 쓰면 세 replica가
    토픽 전체를 중복으로 읽거나 체크포인트 디렉터리를 두고 충돌한다. "수평 확장"을 매니페스트
    수준 숫자놀음이 아니라 실제로 의미 있게 만들려면 컨슈머 단(애플리케이션 코드)까지 손대야
    했다.
  - `readings.raw`를 3파티션으로 늘리고(`kafka.yaml`의 `KAFKA_NUM_PARTITIONS`), 각 replica가
    `POD_NAME`(`streaming-0`/`1`/`2`)의 끝자리로 자기 ordinal과 같은 번호의 파티션 1개만
    `assign` 모드로 정적으로 담당한다(`kafka_to_timescaledb.assigned_partitions`).
  - StatefulSet을 쓰는 이유는 정체성이 두 군데서 필요해서다: (1) 파드 이름이 재시작해도
    `streaming-0/1/2`로 고정돼야 같은 파티션을 계속 담당한다 — Deployment 파드는 재시작마다
    이름이 랜덤 해시로 바뀐다. (2) `volumeClaimTemplates`로 replica마다 전용 체크포인트 PVC를
    가져서, 재시작 후에도 `streaming-0`은 항상 자기 체크포인트로 돌아온다 — 파티션과
    체크포인트가 엇갈리면 ADR-0006의 멱등성 증명 자체가 깨진다.

- **결정 5 — 스테이트풀/스테이트리스를 배포 단위 선택으로 명확히 구분한다**
  - 스테이트풀(영속 데이터 + 정체성 필요): `timescaledb`, `kafka`, `mongodb`, `minio`,
    `streaming` → 전부 StatefulSet + `volumeClaimTemplates`.
  - 스테이트리스(요청마다 새로 계산, 정체성 불필요): `api`, `collector`, `simulator`,
    `airflow-webserver`, `airflow-scheduler`, `grafana`, `prometheus` → Deployment.
    특히 `api`는 replicas: 2로 일부러 둬서 "ClusterIP Service가 그냥 라운드로빈으로 분산해주는"
    가장 단순한 수평 확장 사례를 streaming의 정적 배정 사례와 대비시켰다(`api.yaml`).

- **결정 6 — Prometheus의 streaming 스크레이프는 `kubernetes_sd_configs`(role: pod)로 동적
  디스커버리한다**
  - streaming은 replica마다 담당 파티션이 다르고 따라서 lag/처리량 지표도 달라 합쳐서 보면
    의미가 없다 — replica별로 개별 스크레이프해야 한다. docker-compose처럼 고정 IP/포트
    하나(`static_configs`)로는 이를 표현할 수 없다.
  - Prometheus Operator의 `ServiceMonitor` CRD 없이, k8s API를 직접 조회하는
    `kubernetes_sd_configs`로 해결했다 — Helm 대신 raw YAML을 고른 이번 단계 방향과 일치하고,
    Operator 설치 없이도 동작한다. 조회 권한을 위한 `ServiceAccount` + `ClusterRole`(pods
    list/get/watch) + `ClusterRoleBinding`이 추가로 필요했다(`prometheus.yaml`).

- **결정 7 — Airflow는 "순서 보장" 대신 "실패 후 자동 재시도로 자가치유"를 따른다**
  - docker-compose는 `depends_on: condition: service_completed_successfully`로
    `airflow-init`(DB 마이그레이션) → `webserver`/`scheduler` 순서를 명시적으로 강제했지만,
    k8s의 Job/Deployment 사이엔 이런 "완료 후 시작" 의존성이 기본 개념으로 없다.
  - 별도 init-container/wait 스크립트를 추가하는 대신 k8s의 기본 사상을 그대로 따랐다:
    `webserver`/`scheduler`는 `airflow-init` Job과 거의 동시에 뜨고 DB 마이그레이션이 끝나기
    전엔 몇 차례 실패(`CrashLoopBackOff`)하지만, Job이 끝나는 순간부터 재시도가 자연스럽게
    성공한다. 이 설계가 실제로 문제없이 수렴하는지는 부록에서 검증 결과로 기록한다.

## 미결 항목 (다음 단계에서 결정 필요)

- **S1 (해결됨):** 샘플링 주기 1초, Asset/Metric 구성, 이상치/결측 비율 — ADR-0004에 기록.
- **S2 (해결됨):** 수집기 언어(Java), 계약 공유 방식(JSON) — 위 ADR-0005에 기록.
- **S3 (해결됨):** 스트리밍 엔진(Spark), 업서트 키/정책, 청크/압축 정책 — 위 ADR-0006에 기록.
- **S4 (해결됨):** 백필 방식, 벤치마크 규모/쿼리 — 위 ADR-0007에 기록.
- **S5 (해결됨):** Bronze 소스, 파티셔닝, Silver 정제, Gold 집계 엔진 — 위 ADR-0008에 기록.
- **S6 (해결됨):** Executor 선택, 메타데이터 DB, Gold 재집계 전략, 관측 가능성 — 위 ADR-0009에 기록.
- **S7 (해결됨):** API 언어(FastAPI), 페이지네이션(keyset), 다운샘플링(nice interval), 대시보드
  (Grafana) — 위 ADR-0010에 기록.
- **S8 (해결됨):** pull/push 메트릭 분리, 품질 임계값(결측 3초/지연 30초), 탐지 전용(자동 정정
  없음) — 위 ADR-0011에 기록.
- **S9 (해결됨):** 로컬 클러스터(Docker Desktop k8s), 매니페스트 방식(raw YAML+kustomize),
  Airflow DAG 배포 방식(이미지에 굽기), streaming 수평 확장 재설계(파티션 정적 배정) — 위
  ADR-0012에 기록.

### 부록: S8 검증 중 발견·수정한 S5 회귀 버그

`docker compose up --build`로 전체 스택을 처음부터 새로 띄워 S8을 검증하던 중,
`lakehouse_daily` DAG의 `aggregate_gold` 태스크(S5)가 실패하는 것을 발견했다. S8 변경과는
무관한 기존 코드였지만, 마침 S8이 추가한 `batch_task_success` 메트릭이 이 실패를 정확히
포착해 Pushgateway/Prometheus에 0으로 찍힌 것을 보고 알아챘다 — 새 관측성이 실제로
작동한다는 의도치 않은 증거이기도 했다.

원인 두 가지(둘 다 의존성 드리프트, 이미지를 새로 빌드하며 처음 드러남):
1. `conn.execute("LOAD httpfs")`만 호출하면 캐시 없는 새 환경에서 자동 설치가 안 되고
   `Install it first using "INSTALL httpfs"` 에러가 난다 — `INSTALL httpfs`를 먼저 명시해야
   한다. 한 번 캐시되면 이후 호출은 거의 비용이 없다.
2. `.arrow()`가 이 duckdb 버전(1.5.4)에서는 `pyarrow.Table`이 아니라
   `pyarrow.lib.RecordBatchReader`를 반환해 `pq.write_table()`/`.num_rows`가 타입 불일치로
   깨졌다 — `.to_arrow_table()`(non-deprecated 안정 API)로 교체해 항상 materialize된
   `Table`을 받도록 고쳤다.

`platform/orchestration/dags/lakehouse_pipeline.py`의 `_aggregate_gold`에서 수정.
`airflow tasks test`로 재현 후 재검증, Pushgateway 값이 0 → 1로 바뀐 것까지 확인했다.

### 부록: S9 실제 배포 중 발생한 장애와 복구 (k8s 첫 적용 시도)

`kubectl apply -k`로 전체 스택을 docker-desktop 클러스터에 처음 띄우는 과정에서 연쇄적으로
네 가지 문제를 겪었다. 마지막 문제는 의도적으로 만든 장애가 아니라 앞선 트러블슈팅 과정
자체가 원인이 된 진짜 운영 사고였고, 복구 과정이 절대 규칙 4(멱등성)가 실전에서 어떻게
작동하는지를 그대로 보여줘서 전부 기록해둔다. (S10에서 할 "의도적 장애 주입"과는 성격이
다르다 — 이건 의도하지 않은 실제 장애였다.)

**1. Kafka가 자기 자신의 DNS를 풀지 못해 영원히 `UnknownHostException`**

`kafka-0` 로그에 `java.net.UnknownHostException: kafka-0.kafka`가 반복됐다. 원인은
닭과 달걀 문제: KRaft 단일 브로커는 자기 자신의 컨트롤러 쿼럼 주소(`kafka-0.kafka:9093`)를
풀어야 시작할 수 있는데, headless Service는 기본값(`publishNotReadyAddresses: false`)이면
Pod가 Ready여야 그 Pod의 DNS 레코드를 공개한다 — Ready 판정 자체가 컨트롤러 연결(브로커
API 응답)에 달려 있어 영원히 안 풀리는 교착이었다. `publishNotReadyAddresses: true`로
Ready 여부와 무관하게 DNS를 즉시 공개해 끊었다(`kafka.yaml`). `kubectl get endpoints kafka
-o jsonpath='{.subsets}'`로 파드 IP가 `notReadyAddresses`에서 `addresses`로 옮겨간 것을
확인해 검증했다.

**2. exec probe 기본 `timeoutSeconds: 1`이 너무 짧아 멀쩡한 컨테이너가 강제로 죽음**

`kafka-broker-api-versions.sh`(JVM 새로 띄움), `mongosh --eval ...`(프로세스 새로 띄움),
`airflow jobs check ...`(Python 인터프리터+Airflow 임포트 새로 띄움) 전부 매번 새 프로세스를
띄우는 CLI라 1초 안에 끝나지 않을 때가 잦았다. `kubectl describe pod`에 `command timed out:
"..." timed out after 1s` → `Killing` 이벤트가 보였다 — 서비스가 실제로 죽은 게 아니라
probe 자체가 시간 안에 못 끝나 kubelet이 강제로 죽인 것이었다. 세 곳 모두
`timeoutSeconds`를 명시적으로 늘렸다(kafka/mongodb 10초, airflow-scheduler 15초).

**3. StatefulSet/Deployment 컨트롤러가 변경을 즉시 반영하지 않음 (Docker Desktop 환경 특성)**

`kafka.yaml` 수정 후에도 기존 `kafka-0` 파드가 새 템플릿으로 재생성되지 않거나, 이후 (4번
사고 복구 중) `kubectl scale statefulset streaming --replicas=0`을 줘도 `spec.replicas`는
0으로 바뀌었는데 실제 파드 삭제(`SuccessfulDelete` 이벤트)가 한참 일어나지 않았다. 두 경우
모두 `kubectl delete pod <name>`으로 직접 우회했다 — PVC는 `volumeClaimTemplates` 소유라
파드를 지워도 보존되므로 데이터 유실 위험은 없었고, 새 템플릿이 이미 반영됐거나(케이스 1)
원하는 replica 수가 이미 0이므로(케이스 2) 재생성되지 않는다는 것을 확인한 뒤 실행했다.

**4. (가장 복잡) 반복된 비정상 종료 → Kafka 로그 단축 → Spark 체크포인트 불일치 →
streaming-0/streaming-2 크래시루프**

위 1~3번을 고치는 과정에서 `kafka-0`가 probe-timeout에 의한 강제 `Kill` + 수동
`kubectl delete pod`로 여러 차례 비정상 종료됐다. PVC(`data-kafka-0`)는 보존됐지만, 그
결과 브로커가 실제로 들고 있는 파티션 로그 오프셋이 줄어들었다(KRaft 단일 노드의
unclean shutdown으로 인한 로그 truncation으로 추정) —
`kafka-get-offsets.sh`로 확인한 실제 최신 오프셋이 `partition 0: 1380`,
`partition 2: 345`였는데, `streaming-0`/`streaming-2`의 Spark 체크포인트는 각각 2352,
588까지 처리했다고 기억하고 있었다.

Spark Structured Streaming은 체크포인트가 기억한 오프셋보다 브로커의 실제 오프셋이
낮아진 걸 감지하면 `failOnDataLoss=true`(기본값) 하에서
`StreamingQueryException: Partition readings.raw-N's offset was changed from X to Y,
some data may have been missed`를 던지고 멈춘다 — 조용히 넘어가지 않고 멈추는 게 의도된
동작이다. `streaming-1`(파티션 1, 메시지 0건)은 영향이 없어 정상 동작했다.

**해결책으로 `failOnDataLoss=false`를 주는 우회는 의도적으로 배제했다** — 에러를 던지는
체크를 꺼버리는 건 근본 원인(stale checkpoint)을 그대로 둔 채 증상만 숨기는 것이고,
이후 또 다른 정합성 문제를 만들 위험이 있다. 대신: 이 데이터는 시뮬레이터가 만든 합성
데이터라 다시 읽어도 손실이 아니라는 판단 하에, ① `streaming` StatefulSet을 0으로
scale down, ② 영향받은 두 replica의 체크포인트 PVC(`checkpoints-streaming-0`,
`checkpoints-streaming-2`)만 정확히 지정해 내용을 삭제(`checkpoints-streaming-1`은
건드리지 않음 — `kubectl run busybox --rm -i --restart=Never --overrides=...`로 해당
PVC 하나만 마운트한 일회성 파드를 띄워 `rm -rf`), ③ 다시 3으로 scale up. 체크포인트가
없으므로 코드에 하드코딩된 `startingOffsets=earliest`(idempotent upsert라 재처리해도
중복 적재 위험 없음, ADR-0006)에 따라 각 파티션을 처음부터 다시 읽기 시작했다.

복구 후 `streaming-0/1/2` 모두 `Running 1/1`, 재시작 0회로 안정화됐고, 로그에 offset
관련 에러가 더 이상 나타나지 않았으며, `kafka-get-offsets.sh`로 오프셋이 다시 증가하는
것을 확인했다(0: 1380→7164, 2: 345→1791). 체크포인트 PVC 내부를 직접 확인해
`streaming-0/1/2`가 각각 `partition-0/1/2`만 갖고 있는 것도 재검증했다 — 정적 파티션
배정이 복구 후에도 깨지지 않았다.

이 사고는 처음부터 의도한 "S10 장애 주입"이 아니라 내가 probe 설정을 디버깅하며 만든
부수적 피해였지만, 결과적으로 이 프로젝트의 핵심 주장("유실 0을 설계하고 증명한다")을
실제 비계획 장애로 검증한 사례가 됐다 — `failOnDataLoss`가 실제로 무음 유실을 막아줬고,
체크포인트 격리(replica별 독립 PVC) 덕분에 영향 범위를 정확히 한정할 수 있었고, 멱등
업서트 덕분에 처음부터 재처리해도 안전했다.

## ADR-0013: S10 장애 주입 — 시나리오 1·3 결과와 Kafka 영속성 버그

S10은 k8s 환경에서만, 시나리오 1→4 순서로 하나씩 진행하기로 했다(CLAUDE.md S10 항목).
시나리오 3(Kafka 파티션 리밸런스)은 단일 브로커 + 파티션 정적 배정 설계상 진짜 리밸런스가
일어나지 않으므로, 사용자와 협의해 "브로커 일시 다운" 테스트로 범위를 좁혔다.

### 시나리오 1: 컨슈머(streaming-0) 강제 종료 → 자동 복구

```bash
kubectl delete pod streaming-0 -n platform
```

StatefulSet 컨트롤러가 5초 만에 동일한 `streaming-0` 식별자로 파드를 재생성했다. 재시작
카운트는 0(파드 자체가 새로 만들어진 것이지 컨테이너가 재시작된 게 아니므로)이었고,
체크포인트 PVC(`checkpoints-streaming-0`)는 파드와 독립적으로 보존되어 있어 끊긴 지점부터
이어 읽었다. 재시작 전후 TimescaleDB row count와 `(asset_id, metric, event_time)` distinct
키 수가 정확히 일치(증가분=유실 없음, distinct=총량 → 중복 없음)해 유실·중복 모두 0임을
확인했다. 이 시나리오는 S3에서 docker-compose로 이미 검증했던 것과 같은 메커니즘(체크포인트
+ 업서트)이 StatefulSet 환경에서도 그대로 성립함을 보여준다.

### 발견된 버그: `KAFKA_LOG_DIRS` 미설정으로 Kafka PVC가 사실상 무용지물

시나리오 1 검증 직후 `kafka-0`가 OOMKilled(메모리 limit 1Gi 초과)되며 부록의 4번 사고와
동일한 stale-checkpoint 패턴이 재발했다. 처음에는 "1Gi가 3파티션 부하에 부족하다"고 판단해
`resources.limits.memory`를 2Gi로 올렸다. 그런데 메모리를 늘린 뒤 **정상적인**
`kubectl delete pod kafka-0`(OOM이 아닌 graceful 종료)로 시나리오 3을 다시 시도했을 때도
완전히 동일한 현상이 재현됐다 — 즉 메모리는 원인이 아니었다.

`kafka-0` 로그를 보면 `LogLoader ... dir=/tmp/kafka-logs`라고 찍혀 있었다. `kafka.yaml`은
PVC를 `/var/lib/kafka/data`에 마운트했지만 `KAFKA_LOG_DIRS` 환경변수를 설정하지 않아,
`apache/kafka:3.8.0` 이미지의 기본값(`/tmp/kafka-logs`)을 그대로 썼다. 컨테이너 안에서
직접 확인하니 `/tmp/kafka-logs`에는 실제 파티션 데이터(`__cluster_metadata-0` 등)가 있었고
`/var/lib/kafka/data`(PVC 마운트 지점)는 비어 있었다 — **PVC가 한 번도 실제로 쓰인 적이
없었다.** `kubectl delete pod`는 파드 전체(컨테이너의 root 오버레이 파일시스템 포함)를
새로 만들기 때문에, `/tmp` 안의 모든 파티션 로그가 파드가 재생성될 때마다 통째로 사라지고
있었다. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`라 토픽은 빈 상태로 즉시 재생성되어 겉으로는
정상처럼 보였지만, Spark 체크포인트는 사라지기 전의 높은 오프셋을 기억하고 있어
`OffsetOutOfRangeException` → `failOnDataLoss` 트리거로 이어졌다.

**수정**: `kafka.yaml`에 `KAFKA_LOG_DIRS=/var/lib/kafka/data`를 추가해 PVC 마운트 경로와
실제 로그 디렉터리를 일치시켰다. 이전에 OOM 대응으로 올린 메모리 limit(2Gi)은 근본 원인은
아니었지만 안전 마진으로 그대로 유지했다.

**검증**: 수정 적용 → 체크포인트 재정리(부록 4번과 동일한 절차: scale 0 → 영향받은
`checkpoints-streaming-0`/`checkpoints-streaming-2`만 정리 → scale 3, `streaming-1`은
미접촉) → streaming 정상화(재시작 0회, DB row 79947→84687로 증가) 확인 후, **다시 한 번**
`kubectl delete pod kafka-0`으로 재시작시켜 진짜 검증했다.

| 시점 | partition 0 offset | partition 2 offset | PVC에 실제 로그 파일 | streaming 재시작 |
|---|---|---|---|---|
| 재시작 전 | 4224 | 1056 | - | - |
| 재시작 후 | 4728 | 1182 | `00000000000000000000.log` 등 존재 | 0회(streaming-0/1/2 전부) |

오프셋이 줄지 않고 오히려 늘었다(재시작 중에도 collector가 계속 메시지를 보냈으므로).
`streaming-0/1/2` 모두 재시작 0회를 유지했고 로그에 offset 관련 에러가 전혀 없었다. DB row
수도 86472까지 끊김 없이 계속 증가했다. PVC가 이제 실제로 영속화 역할을 하고 있음을 확인했다.

### 시나리오 3 최종 결과: 두 번 다 기록

같은 "Kafka 브로커 일시 다운"이 두 가지 다른 경로로 검증됐다 — 둘 다 의미가 있어 함께
남긴다.

1. **조직적 발생(OOMKilled, 버그 수정 전)**: 메모리 limit 초과로 우연히 발생. stale
   checkpoint로 인한 크래시루프 재현 → 체크포인트 재정리로 1차 복구. 이 시점엔 근본 원인
   (`KAFKA_LOG_DIRS` 누락)을 몰랐기 때문에 "메모리 부족"으로 잘못 진단했었다.
2. **의도적 재현(graceful delete, 버그 수정 전)**: "정상 종료"로 시도했는데도 1번과 동일한
   증상이 재현되어, 메모리가 아니라 Kafka 데이터가 애초에 영속화되지 않고 있다는 걸
   깨닫는 계기가 됐다.
3. **버그 수정 후 재검증(graceful delete)**: 위 표와 같이 데이터 유실 없음, streaming
   영향 없음을 확인 — 이게 "정상적으로 동작해야 하는" 시나리오 3의 최종 결과다.

이 흐름 자체가 디버깅 과정의 좋은 예시였다: 첫 증상(OOM)에 대한 가장 그럴듯한 설명(메모리
부족)으로 수정했지만, 같은 증상이 다른 조건(정상 종료)에서도 재현되는 것을 보고 가설이
틀렸음을 알아채 진짜 원인(PVC 마운트 경로와 실제 로그 디렉터리 불일치)을 찾아냈다. 만약
"메모리를 늘렸으니 해결됐다"고 멈췄다면, k8s 환경에서 Kafka가 사실상 한 번도 영속화되지
않는 채로 운영됐을 것이다 — README에 적을 "유실 0 보장" 주장 자체가 거짓이 될 뻔했다.

### 시나리오 2: TimescaleDB 일시 다운 → streaming 재연결 복구

```bash
kubectl scale statefulset timescaledb -n platform --replicas=0   # 07:29:47 다운
# ... 관찰 ...
kubectl scale statefulset timescaledb -n platform --replicas=1   # 07:31:09 복구 (약 82초 다운)
```

DB가 내려간 동안 `streaming-0`/`streaming-2`(메시지가 있는 파티션)가 `Error` 상태로 죽었다.
로그를 보면 원인은 `psycopg2.OperationalError: could not translate host name "timescaledb"
to address: No address associated with hostname` — DB Service의 엔드포인트가 사라지며
DNS 자체가 안 풀린 것이다. 적재 코드(`kafka_to_timescaledb.py`의 `foreachBatch` 콜백)에
이 예외를 잡아 재시도하는 로직이 없어 그대로 Python 예외가 Spark까지 전파됐고,
`StreamingQueryException`(`STREAM_FAILED`)으로 쿼리 전체가 죽으며 컨테이너가 종료됐다.
메시지가 0건인 `streaming-1`은 애초에 배치를 커밋할 게 없어 영향이 없었다.

즉 이 파이프라인은 **DB 장애에 대한 재시도를 코드 레벨에서 직접 구현하지 않고, k8s의 파드
재시작 메커니즘에 위임**하는 전략이다 — 컨테이너가 죽으면 k8s가 backoff를 두고 재시작시키고,
재시작된 Spark 쿼리는 체크포인트가 기억하는 지점부터 이어서 시작한다. DB가 다시 떠 있으면
재시작이 성공해 자연 복구되고, 떠 있지 않으면 다시 같은 이유로 죽는다 — 결과적으로
"DB가 돌아올 때까지 일정 backoff 간격으로 계속 재시도"하는 것과 동치다.

DB 복구(07:31:09) 후 `streaming-0`/`streaming-2`는 재시작 3회(backoff 누적) 끝에 다시
`1/1 Running`으로 안착했고, 이후 추가 관찰에서도 재시작 횟수가 늘지 않아 안정화를 확인했다.
DB가 내려가 있던 동안 Kafka에 계속 쌓인 backlog를 끊김 없이 따라잡았다:

| 시점 | row count | distinct(asset_id, metric, event_time) |
|---|---|---|
| 다운 직전 | 89301 | 89301 |
| 복구 40초 후 | 92127 | 92127 |
| 복구 80초 후 | 92862 | 92862 |

매 시점 `count = distinct`가 정확히 일치해 중복 적재가 전혀 없었다(업서트 멱등성, ADR-0006).
row count가 다운 시점 이후로도 끊김 없이 계속 증가해 유실도 없었다. **다만 이 복구는
재시도 간격을 코드가 통제하지 못하고 k8s CrashLoopBackOff의 backoff 곡선에 종속된다는
한계가 있다** — DB 장애가 짧으면 문제없지만, k8s의 backoff가 수 분 단위로 길어질 수 있는
환경에서는 체감 복구 시간이 늘어날 수 있다. S8의 모니터링(streaming pod 재시작 카운트,
consumer lag)으로 이런 상황을 탐지할 수 있지만, 코드 레벨의 명시적 재연결 재시도는
이 프로젝트 범위에서는 구현하지 않았다(추후 개선 여지로 남겨둠).

### 시나리오 4: 늦게 도착하는 데이터 → event_time/ingest_time 분리, 지연 탐지 검증

**왜 collector를 직접 멈추는 방식을 쓰지 않았나**: collector는 Modbus를 1초 주기로
pull-polling하며, `eventTime`은 폴링 직전, `ingestTime`은 검증 직후(Kafka publish 직전)에
같은 메서드 안에서 거의 동시에 찍힌다(`ModbusPoller.handleOneMetric`). Modbus 자체에
버퍼링 개념이 없어 collector를 멈췄다 켜도 그 사이의 샘플이 나중에 "늦게" 들어오는 게
아니라 그냥 영원히 유실된다 — 즉 collector를 멈추는 실험은 "지연 도착"이 아니라 "유실"을
재현하는 실험이라 시나리오 4의 취지와 맞지 않는다. 또한 `ingestTime`은 비동기
`kafkaTemplate.send()` 호출 *이전*에 캡처되므로, Kafka 쪽 백프레셔를 인위로 만들어도
이 필드에는 반영되지 않는다. 그래서 **탐지 로직(검증 대상)을 직접 e2e로 검증**하는 방식을
택했다 — TimescaleDB에 `ingest_time - event_time` 갭이 임계값(30초, ADR-0011)을 넘는
합성 레코드를 하나 직접 삽입하고, S8 품질 점검 파이프라인이 정상적으로 잡아내는지 본다.

```sql
INSERT INTO readings (event_time, ingest_time, asset_id, asset_type, metric, value, unit, quality)
VALUES (now() - interval '60 seconds', now(), 'TEST-LATE-ARRIVAL-01', 'test', 'test_metric', 1.0, 'unit', 'good');
```

```bash
kubectl exec <airflow-webserver> -n platform -- airflow dags trigger data_quality_check
```

`data_quality_check` DAG(10분 주기, `orchestration/dags/data_quality_check.py`)가
`batch.quality_check.run()`을 호출해 최근 30분치 `readings`를 가져와
`detect_late_arrivals()`(임계값 30초, `batch/quality.py`)를 돌린다. 결과:

```
WARNING - [data-quality] 지연 도착 1건 발견 (최근 30분, 임계값 30.0초)
INFO - [data-quality] 완료: {'checked_rows': 26953, 'n_gaps': 3, 'n_outliers': 118, 'n_late': 1}
```

합성 레코드 1건이 정확히 `n_late: 1`로 잡혔고, Pushgateway에도 노출됐다(Grafana 품질
대시보드가 보는 지표):

```
quality_check_late_arrivals_total{job="data_quality_check",task_id="quality_check"} 1
```

탐지 후 합성 레코드는 `DELETE FROM readings WHERE asset_id = 'TEST-LATE-ARRIVAL-01'`로
정리했다(실제 운영 데이터를 오염시키지 않기 위함). 탐지는 ADR-0011 원칙대로 **로그+알림+
메트릭만 하고 자동 정정(레코드 수정/삭제)은 하지 않는다** — 늦게 도착한 데이터도 유효한
관측값일 수 있어, 무엇을 "정상"으로 되돌릴지는 사람이 판단할 문제이기 때문이다.

### 시나리오 4 작업 중 발견한 별개 버그: airflow-scheduler OOM 크래시루프

시나리오 4의 DAG 수동 트리거가 `queued`에서 멈춰 진행되지 않아 살펴보니
`airflow-scheduler`가 OOMKilled로 26회 재시작 중이었다(이전 시나리오들과는 무관 — 발생
시점이 더 이전부터였다). 원인은 다음 조합이다:

- `AIRFLOW__CORE__EXECUTOR: LocalExecutor` — 태스크가 scheduler 컨테이너와 **같은 메모리
  cgroup 안에서 자식 프로세스로 실행**된다.
- `lakehouse_daily` DAG가 `catchup=True`(`orchestration/dags/lakehouse_pipeline.py`)라
  `start_date` 이후 밀린 날짜를 자동으로 백필한다. Polars/DuckDB 기반 `transform_silver`
  태스크 여러 날짜분이 `data_quality_check`와 동시에 LocalExecutor 큐에 올라가 메모리
  1Gi(기존 limit)를 초과해 OOMKilled됐다.
- scheduler 컨테이너 전체가 죽으면 그 안에서 자식 프로세스로 떠 있던 태스크들도 함께
  죽는데, 재시작된 scheduler는 같은 백로그를 다시 큐에 올려 또 OOM나는 패턴이 26회
  반복됐다(태스크 로그의 `try_number`가 30을 넘어 있었다).

수정은 kafka 메모리 버그와 같은 패턴(리소스 부족을 충분한 여유로 해결)으로, scheduler의
`resources.limits.memory`를 `1Gi → 3Gi`(requests도 `512Mi → 1Gi`)로 올렸다
(`platform/deploy/k8s/base/airflow.yaml`). 적용 후 새 파드가 재시작 없이 안착했고,
밀려있던 `data_quality_check` 수동/스케줄 실행이 전부 `success`로 완료됐다.

이 버그는 S10이 의도적으로 주입한 장애가 아니라 **운영 중 우연히 발견한 실제 장애**다 —
CLAUDE.md가 요구하는 "측정으로 증명, 실패를 먼저 재현" 원칙과 같은 맥락에서, 발견 즉시
숨기지 않고 원인을 추적해 고치고 여기에 남긴다. catchup 백필이 무거운 배치와 한 컨테이너
메모리를 공유하는 구조는 데이터가 더 커지면(또는 backfill 구간이 더 길면) 다시 재발할 수
있는 잠재 위험으로, `LocalExecutor` 대신 `CeleryExecutor`/`KubernetesExecutor`로 태스크
실행을 scheduler 프로세스와 분리하는 것이 근본적 해결책이지만, 이 프로젝트 규모(로컬
단일 노드 k8s)에서는 과한 복잡도라 판단해 메모리 여유 확보로 대응했다(트레이드오프 기록).

## ADR-0014: S11 GitHub Actions CI 범위

테스트는 두 종류로 나뉜다 — (1) 순수 단위 테스트(contracts 스키마, batch.quality 함수,
키 생성 로직 등 입력→출력만 검증), (2) 실제 의존성(TimescaleDB/Kafka)이 있어야 의미 있는
통합 테스트. 기존 pytest 스위트는 이미 "Docker/필요 컨테이너가 없으면 자동 skip"
패턴(`pytest.mark.skipif` 또는 픽스처 안에서 `pytest.skip`)으로 작성돼 있어, CI에 의존성을
하나도 안 띄워도 빌드 자체는 항상 초록색이 된다 — 하지만 그러면 "테스트가 통과한다"는
주장의 실질적 의미가 약해진다(통합 테스트가 전부 조용히 skip됐을 수 있으니까).

그래서 CI는 절충안을 택했다:

- **Python (`platform-tests` job)**: `docker compose`로 `timescaledb`/`kafka`만 띄운다
  (둘 다 공식 이미지라 빌드 불필요, 기동이 빠르다). `api`/`streaming`/`collector`/`airflow`
  같은 커스텀 이미지는 띄우지 않는다 — 빌드 시간이 CI를 느리게 만들고, 이 프로젝트의
  핵심 주장(스키마 검증, 적재 멱등성, 품질 탐지, API 응답)을 검증하는 데는 DB와 브로커만
  있으면 충분하기 때문이다. 그 결과 `streaming/tests/test_recovery.py`(실제
  `platform-streaming` 컨테이너를 SIGKILL하는 컨테이너 레벨 테스트, S3/S10의 핵심 증거)는
  CI에서는 여전히 skip되고, 로컬에서 `docker compose up -d --build timescaledb kafka
  streaming` 후 수동 실행으로만 검증한다 — 이 한계를 README/decisions에 명시해 "CI가 전부
  검증한다"는 과장을 피한다.
- **Java (`java-tests` job)**: `./gradlew test`를 그대로 돌린다. 로컬 Windows Docker
  Desktop에서는 docker-java의 named-pipe 호환성 문제로 Testcontainers가 동작하지 않아
  `ModbusPollerIntegrationTest`를 skip 처리해왔는데(위 "운영 노트" 참고), GitHub Actions의
  Linux 러너는 표준 유닉스 소켓 경로를 쓰므로 이 문제가 재현되지 않을 것으로 예상된다 —
  CI가 이 가설을 실제로 검증하는 첫 자리다. `gradlew`가 Windows에서 커밋되어 git에 실행
  비트가 없어(`100644`) CI 스텝에서 `chmod +x`를 먼저 해준다.

CLAUDE.md가 요구하는 "가능한 곳은 Testcontainers로 실제 의존성 기동" 원칙은 Java 쪽에서
충족하고, Python 쪽은 Testcontainers 대신 docker-compose 서비스 기동으로 동일한 효과(진짜
DB/브로커에 대한 검증)를 낸다 — 두 언어가 이미 다른 패턴(pytest skip-if-unavailable vs
JUnit5 Testcontainers)으로 쓰여 있던 기존 코드를 그대로 살리는 선택이다.
