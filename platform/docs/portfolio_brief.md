# 포트폴리오 PPTX 제작용 소스 자료

> 이 문서는 PPTX(취업 포트폴리오 발표자료)를 만들기 위해 Claude에게 통째로 넘기는 원본 자료다.
> 산업 시계열 데이터 플랫폼 프로젝트의 아키텍처, 기술 스택, 설계 결정, 그리고 **실제로 겪은
> 트러블슈팅 사례**를 정리했다. 트러블슈팅 사례는 "코드가 안 됐다 → 고쳤다"가 아니라
> 진단 과정(가설 → 반증 → 재진단)까지 포함해뒀다 — 면접관에게 어필할 가장 강한 소재이므로
> 슬라이드 구성 시 비중 있게 다뤄달라.

## 0. 한 줄 소개 / 왜 이 프로젝트인가

산업 AI 회사의 데이터 인프라 엔지니어가 매일 마주하는 문제 — 공장 설비가 끊임없이 쏟아내는
시계열을 **유실 없이, 정합성을 지키며, 대용량으로 흐르게 만들고, 실시간과 배치 양쪽에서
쓸 수 있게 저장·서빙하는 일** — 을 미니어처로, 그러나 진짜 인프라 수준의 설계 결정으로
구현한 포트폴리오. 평가축은 기능 개수가 아니라 **데이터 정합성·스키마 설계·파이프라인
안정성·운영(장애 대응)**의 깊이.

핵심 한 문장: **"수집부터 저장·쿼리까지 유실 0을 설계하고, 실제로 장애를 일으켜 증명했다."**

## 1. 전체 아키텍처 (다이어그램 슬라이드용)

```
[simulator: Modbus TCP, 5 Asset×15 스트림, 1Hz]
        │ Modbus TCP
        ▼
[collector: Java/Spring Boot — 데이터 계약 검증]
        │ valid                       │ invalid
        ▼                             ▼
[Kafka: readings.raw]        [Kafka: readings.dead-letter]
        │
        ▼
[streaming: Spark Structured Streaming — checkpoint 기반 at-least-once]
        │ upsert(idempotent)
        ▼
[TimescaleDB: readings 하이퍼테이블 + readings_1m 연속집계] ──┐
        │ 일별 배치 읽기                                      │
        ▼                                                    │
[Airflow: lakehouse_daily DAG] → [batch: Polars 정제 + DuckDB 집계]
        │ Bronze→Silver→Gold (파티션 덮어쓰기, idempotent)     │
        ▼                                                    │
[MinIO: Parquet Lakehouse] ───────────────────────────────────┤
        │ DuckDB httpfs                                       │
        ▼                                                    ▼
[api: FastAPI — 키셋 페이지네이션, 다운샘플링]  ←──────[Grafana 대시보드]
                                                              ▲
[Prometheus ← collector/streaming(pull), Airflow/품질잡(push via Pushgateway)]
```

5단계: **수집(simulator→collector) → 메시징/실시간(Kafka→Spark) → 저장(TimescaleDB +
MinIO Lakehouse, 이중 경로) → 서빙(FastAPI+Grafana) → 운영(Prometheus+Airflow 품질잡)**.

전체 시스템은 **Kubernetes**(Docker Desktop 내장)에도 배포했다 — StatefulSet(영속 데이터:
TimescaleDB/Kafka/MongoDB/MinIO/streaming) vs Deployment(무상태: api/collector/simulator/
airflow/grafana/prometheus)로 명확히 구분.

## 2. 기술 스택 (슬라이드: 레이어별 표)

| 레이어 | 기술 | 비고 |
|---|---|---|
| 언어 | Python 3.11(주축), Java 17 + Spring Boot 3.x | "Python+Java 둘 다 다룬다" 증명 |
| 수집 | pymodbus(Modbus TCP) | 정수 레지스터 ×10/×100 단위 변환까지 구현 |
| 메시징 | Apache Kafka (KRaft, 단일 브로커→3파티션 정적 배정) | |
| 실시간 처리 | Spark Structured Streaming | local[*], 체크포인트 기반 at-least-once |
| 배치 처리 | Polars + DuckDB | 메달리온(Bronze/Silver/Gold) |
| 시계열 DB | TimescaleDB(PostgreSQL 확장) | 하이퍼테이블, 연속집계, 압축 |
| Lakehouse | Parquet + MinIO(S3 호환) + DuckDB httpfs | 스토리지/컴퓨트 분리 |
| 오케스트레이션 | Apache Airflow (LocalExecutor) | catchup 백필, XCom 관측성 |
| API/대시보드 | FastAPI, Grafana | 키셋 페이지네이션, nice-interval 다운샘플링 |
| 모니터링 | Prometheus + Grafana + Pushgateway | pull(상시 프로세스) / push(배치 잡) 이원화 |
| 인프라 | Docker Compose → Kubernetes | StatefulSet/Deployment 구분, kustomize |
| 패키지 | uv(Python), Gradle Groovy DSL(Java) | |
| 테스트 | pytest, JUnit5 + Testcontainers | |
| CI | GitHub Actions | DB+브로커 실 기동 후 테스트 |

## 3. 핵심 설계 결정 & 트레이드오프 (슬라이드 3~4장 분량)

### 3-1. 유실 0 + 멱등성 — 이 프로젝트의 핵심 주장

세 지점을 의식적으로 설계:
1. collector→Kafka: ack 대기 + 검증 실패는 dead-letter로 격리(버리지 않음)
2. Kafka→Spark→TimescaleDB: **"쓰기 → 체크포인트 커밋"** 순서 고정. 중간에 죽으면 같은
   배치가 재처리되지만 upsert 키 `(event_time, asset_id, metric)`가 멱등성을 보장 →
   at-least-once + 멱등 적재 = 실질적 exactly-once
3. 배치: 날짜 파티션 **덮어쓰기**라 재실행해도 중복 없음

**왜 exactly-once(Kafka 트랜잭션)를 안 썼나**: 구현 복잡도 대비 이득이 적다. "두 번 보내도
결과가 같다"는 멱등성만 있으면 "정확히 한 번 보낸다"는 강한 보장이 굳이 필요 없다.

### 3-2. 실시간 + 배치 두 경로(Lambda 아키텍처)를 둔 이유

실시간 경로만 두면 장기 보존/대규모 재분석에 비효율(행 기반, 인덱스 비용). 배치 경로만
두면 신선도 부족(최소 일 단위 지연). "지금 이상 징후를 보면서 동시에 지난 분기 추세도
분석"하려는 산업 현장 요구는 한 경로로 못 채운다.

### 3-3. TimescaleDB vs Lakehouse — 실측으로 가설을 뒤집은 사례

설계 당시 예상: "좁은 조회는 TimescaleDB, 넓은 범위 집계는 DuckDB가 경쟁력 있을 것."
실제로 8일치(~9.4M행) 규모에서 측정해보니 **TimescaleDB가 3개 쿼리(기간 집계/다운샘플링/
최근값) 전부 우세**했다(아래 4절 수치 참고). "측정으로 증명"했더니 가설이 틀렸다는 걸
확인한 것 자체가 유의미한 결과 — 데이터 규모가 더 커지면(수개월 이상) 역전될 수 있다는
가설은 열어뒀다. **이 반전 자체가 면접에서 "성급한 결론을 내리지 않고 직접 측정해 검증하는
습관"을 보여줄 좋은 소재.**

### 3-4. Python vs Java, 어디에 왜

Python(주축): 시뮬레이터, 스트리밍(PySpark), 배치(Polars/DuckDB), API(FastAPI),
오케스트레이션(Airflow) — 데이터 인프라 생태계가 Python 중심이라 자연스러운 선택.
Java/Spring(collector만): 고빈도 폴링(1Hz×15스트림)+스키마 검증처럼 "단순하지만 끊기면
안 되는" 입구 컴포넌트에 타입 안정성과 운영 성숙도(Actuator)가 맞다고 판단.

### 3-5. Kubernetes에서 streaming을 어떻게 수평 확장했나 (기술적으로 가장 까다로웠던 결정)

Spark Structured Streaming은 Kafka 컨슈머 그룹 리밸런스에 참여하지 않고 체크포인트로
오프셋을 관리한다 — 그래서 `Deployment replicas: 3`을 그냥 쓰면 세 replica가 토픽 전체를
중복으로 읽거나 체크포인트가 충돌한다. 해결: Kafka 토픽을 3파티션으로 늘리고, 각 replica가
`POD_NAME`(`streaming-0/1/2`)의 ordinal과 같은 번호의 파티션 1개만 정적으로 담당
(`assign` 모드). StatefulSet을 쓴 이유는 (1) 파드 이름이 재시작해도 고정돼야 같은 파티션을
계속 담당, (2) replica별 전용 체크포인트 PVC가 필요해서.

### 3-6. 데이터 품질: 탐지에 집중, 자동 정정 안 함

"이상치"와 "설비 고장"은 통계적으로 구분 불가 — 자동 정정하면 진짜 장애 신호를 지울 위험.
Reading은 불변(immutable)으로 유지해 감사 가능성(audit trail)을 보존하고, 판단은 운영자가
내리도록 로그+웹훅 알림+Prometheus 메트릭까지만 책임진다.

## 4. 실측 벤치마크 (숫자가 들어가는 슬라이드)

### S4 — TimescaleDB 단독 쿼리 성능 (907만 건, 7일치, 5 Asset×15 스트림×1Hz)

- 다운샘플링(1초→1분): **연속집계로 181ms → 16.8ms, 약 10.8배 가속**
- 기간 집계: 청크 pruning으로 범위가 2.3배 넓어져도 지연 증가는 ~12%에 그침
- 최근값 조회: 복합 인덱스 적용 시 `EXPLAIN ANALYZE`에서 `Filter`+`Rows Removed`가
  사라지고 `Index Cond`로 전환 — 스트림 수가 늘수록 격차가 벌어지는 구조적 보장

### S5 — TimescaleDB vs DuckDB/Parquet (8일치 Silver, ~9.4M행, 1 warm-up + 5회 측정)

| 쿼리 | TimescaleDB (median) | DuckDB/Parquet (median) | 결과 |
|---|---|---|---|
| 기간 집계(3일) | 29.50ms | 35.72ms | TimescaleDB 우세 |
| 1분 다운샘플링 | 21.52ms (연속집계) | 114.01ms | TimescaleDB 압도 |
| 최근값(15 스트림) | 1.91ms | 77.46ms | TimescaleDB 압도 |

해석: 이 규모에서는 TimescaleDB 청크 pruning+인덱스가 DuckDB의 파일 오픈/파싱 오버헤드를
이미 이긴다 — DuckDB의 컬럼 스캔 이점은 더 큰 스캔량(수개월+)에서 발휘될 것으로 추정(가설,
미검증).

## 5. 트러블슈팅 — 실제로 겪은 사고와 디버깅 과정 (포트폴리오 핵심 소재)

> 아래는 전부 **의도한 시나리오가 아니라 실제로 부딪힌 문제**(S10의 "의도적 장애 주입"과는
> 별개)다. 진단 과정의 "처음 가설이 틀렸고, 재현 조건을 바꿔보고 진짜 원인을 찾았다" 흐름이
> 핵심이니 슬라이드에서 이 서사를 살려달라.

### 5-1. ★★★ Kafka 비정상 종료 → 체크포인트 불일치 → streaming 크래시루프 (가장 복잡했던 사고)

k8s 환경 디버깅 중 Kafka 파드가 probe-timeout 강제 종료 + 수동 재시작을 여러 차례 겪으며
브로커의 실제 파티션 오프셋이 줄어들었다(unclean shutdown으로 인한 로그 truncation).
Spark 체크포인트는 사라지기 전의 더 높은 오프셋을 기억하고 있어
`StreamingQueryException: Partition readings.raw-N's offset was changed from X to Y,
some data may have been missed`로 streaming-0/streaming-2가 죽었다.

**의도적으로 배제한 우회책**: `failOnDataLoss=false`. 에러 체크를 꺼버리는 건 근본 원인을
숨기고 또 다른 정합성 문제를 만들 위험이 있다고 판단.

**실제 복구**: ① streaming StatefulSet을 0으로 scale down → ② **영향받은 두 replica의
체크포인트 PVC만 정확히 지정**해 삭제(`checkpoints-streaming-1`은 손대지 않음, 일회성
busybox 파드로 해당 PVC 하나만 마운트) → ③ 3으로 scale up, `startingOffsets=earliest`로
처음부터 재처리(멱등 upsert라 중복 위험 없음). 복구 후 재시작 0회, 오프셋 정상 증가,
파티션-replica 매핑도 깨지지 않음을 확인.

**왜 강한 소재인가**: "유실 0을 설계했다"는 주장을 실제 비계획 장애로 검증한 사례. 체크포인트
격리(replica별 독립 PVC) 덕분에 영향 범위를 정확히 한정할 수 있었고, 멱등 업서트 덕분에
처음부터 재처리해도 안전했다는 게 설계와 실전이 맞아떨어진 증거.

### 5-2. ★★★ "메모리 부족"이라는 잘못된 첫 진단 → 가설을 반증하고 진짜 원인을 찾은 과정

S10 장애 주입 중 `kafka-0`가 OOMKilled되며 5-1과 동일한 증상(체크포인트 불일치)이
재발했다. 처음엔 "메모리 1Gi가 3파티션 부하에 부족하다"고 진단해 2Gi로 늘렸다.

**그런데** 메모리를 늘린 뒤 **OOM이 아닌 정상적인** `kubectl delete pod kafka-0`(graceful
종료)로 다시 시도했는데도 **완전히 동일한 현상이 재현**됐다 — 이 시점에 "메모리는 원인이
아니다"라는 게 명확해졌다.

**진짜 원인**: `kafka.yaml`이 PVC를 `/var/lib/kafka/data`에 마운트했지만 `KAFKA_LOG_DIRS`
환경변수를 설정하지 않아 이미지 기본값(`/tmp/kafka-logs`)을 그대로 쓰고 있었다 —
**PVC가 한 번도 실제로 쓰인 적이 없었다.** 파드가 재생성될 때마다 `/tmp` 안의 모든
파티션 로그가 통째로 사라지고 있었던 것. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`라 토픽이
빈 상태로 즉시 재생성되어 겉으로는 정상처럼 보였다.

**수정**: `KAFKA_LOG_DIRS=/var/lib/kafka/data` 추가. 재검증 결과 재시작 전후 오프셋이
줄지 않고 늘었고(4224→4728, 1056→1182), PVC 안에 실제 로그 파일(`*.log`)이 존재함을
확인했다.

**왜 강한 소재인가**: 첫 증상(OOM)에 대한 "가장 그럴듯한 설명"으로 수정했지만, 같은 증상이
다른 조건(정상 종료)에서도 재현되는 걸 보고 가설이 틀렸음을 인지하고 재진단한 사례 —
"고친 줄 알았는데 재현 조건을 바꿔보니 아니었다"는 디버깅 태도를 보여준다. 만약 "메모리를
늘렸으니 해결됐다"고 멈췄다면 k8s 환경에서 Kafka가 사실상 한 번도 영속화되지 않은 채
운영됐을 것 — README의 "유실 0 보장" 주장 자체가 거짓이 될 뻔했다.

### 5-3. Kafka가 자기 자신의 DNS를 못 풀어 영원히 부팅 실패하는 닭과 달걀 문제

k8s 첫 배포 시 `kafka-0`가 `UnknownHostException: kafka-0.kafka`를 반복. 원인: KRaft
단일 브로커는 자기 컨트롤러 쿼럼 주소를 풀어야 시작되는데, headless Service 기본값
(`publishNotReadyAddresses: false`)은 Pod가 Ready여야 DNS를 공개한다 — Ready 판정 자체가
컨트롤러 연결에 달려 있어 영원히 안 풀리는 교착. `publishNotReadyAddresses: true`로
해결, `kubectl get endpoints`로 파드 IP가 notReadyAddresses→addresses로 옮겨간 것을
확인해 검증.

### 5-4. exec probe 타임아웃이 너무 짧아 멀쩡한 컨테이너를 강제로 죽임

`kafka-broker-api-versions.sh`/`mongosh`/`airflow jobs check` 전부 매번 새 프로세스를
띄우는 CLI라 기본 `timeoutSeconds: 1` 안에 안 끝날 때가 잦았다. `kubectl describe pod`의
`command timed out ... Killing` 이벤트로 "서비스가 죽은 게 아니라 probe가 죽인 것"임을
확인 — kafka/mongodb는 10초, airflow-scheduler는 15초로 늘려 해결.

### 5-5. Airflow scheduler OOM 크래시루프 — LocalExecutor + catchup 백필의 메모리 경합

별개 시나리오 작업 중 `airflow-scheduler`가 OOMKilled로 26회 재시작 중인 걸 발견.
`LocalExecutor`는 태스크를 scheduler와 **같은 메모리 cgroup 안에서 자식 프로세스로**
실행하는데, `catchup=True`인 DAG가 밀린 날짜를 자동 백필하며 Polars/DuckDB 태스크
여러 개가 동시에 떠 1Gi 메모리 limit을 초과했다. scheduler가 죽으면 자식 태스크도 같이
죽고, 재시작된 scheduler가 같은 백로그를 다시 큐에 올려 OOM이 반복되는 패턴(`try_number`
30+). 메모리 limit을 1Gi→3Gi로 올려 해결 — 근본적 해결(CeleryExecutor로 태스크 실행
분리)은 이 규모에서 과하다고 판단해 트레이드오프로 기록.

### 5-6. S5 벤치마크 스크립트가 작성만 되고 한 번도 실행된 적이 없었던 것을 S11에서 발견

S11 마감 작업 중 "측정으로 증명" 원칙을 지키려고 이전에 작성해둔 `compare.py`(TimescaleDB
vs DuckDB 비교)를 실제로 돌려봤더니 한 번도 실행된 적이 없었다는 걸 깨달았다 — 실행하자마자
버그 3개가 드러났다: ① `LOAD httpfs`만 호출하면 확장 캐시가 없는 환경에서 실패(이전에
다른 파일에서 이미 고쳤던 버그가 이 스크립트에는 반영 안 됨), ② DuckDB의 타임존 함수가
필요로 하는 `pytz`가 의존성에 빠져있음, ③ 출력 경로를 `Path(__file__).parents[3]`으로
계산해서 editable/non-editable 설치 위치에 따라 결과 파일이 엉뚱한 곳에 저장됨. 셋 다
고치고 나서야 진짜 벤치마크 수치(위 4절)를 얻을 수 있었다.

**왜 소재가 되는가**: "작성했다"와 "검증했다"는 다르다는 것을 보여주는 사례 — 코드가
존재한다고 안심하지 않고 실제로 실행해 검증하는 습관.

### 5-7. 로컬 환경(Windows) 특유의 문제들 — 플랫폼 차이를 이해하고 격리한 사례

- **Testcontainers가 Windows Docker Desktop에서 동작 안 함**: docker-java 클라이언트와
  Docker Desktop의 named-pipe 프로토콜 호환성 문제로 추정(`docker info`/`docker compose`는
  정상 동작하므로 Docker 자체 문제는 아님). 해당 통합 테스트는 Docker 가용성을 먼저
  확인해 자동 skip 처리하고, 별도 수동 검증(`@Disabled` 테스트를 한 번 켜서 확인)으로
  로직 자체는 정상임을 별도 증명. CI(Linux 러너)에서는 재현 안 될 것으로 예상하고 실제로
  CI에서 검증.
- **한국어 사용자 경로 + CPython site.py 인코딩 버그**: 이 머신의 사용자 경로에 한글이
  포함되어 있는데, `uv sync`의 editable install이 만드는 `.pth` 파일이 이 경로를 담으면
  CPython 3.11의 `site.py`가 cp949로 잘못 디코딩해 **Python 인터프리터 자체가 부팅 실패**한다
  (`PYTHONUTF8=1`도 이 코드 경로엔 안 먹힘). 모든 `uv sync`/`uv run`을 `--no-editable`로
  강제해 회피.
- **Windows 기본 코드페이지(cp949)로 subprocess 출력을 읽다 한글 로그에서 깨짐**:
  `docker logs -f`로 한글이 섞인 로그를 읽는 테스트가 `UnicodeDecodeError`로 실패 —
  `subprocess.Popen(..., encoding="utf-8", errors="replace")`로 명시해 해결.
- **WSL2 디스크 용량 한계로 백필 규모를 실시간으로 조정**: 원래 30일(~3,890만 건) 목표로
  백필하던 중 약 2,000만 건 적재 시점에 호스트 디스크가 7.4GB까지 줄어 Docker Desktop의
  WSL2 백엔드가 응답을 멈췄다. WSL2 가상 디스크(.vhdx)는 한 번 커지면 자동으로 안 줄어드는
  특성을 이해하고, 백필 규모를 7일(~907만 건)로 낮춰 안전하게 완료 — "대용량을 가정한 설계"
  원칙이 로컬 인프라 한계와 부딪힌 실제 경험.

## 6. 장애 주입 시나리오 결과 (S10, 슬라이드용 요약 표)

| # | 시나리오 | 방법 | 결과 |
|---|---|---|---|
| 1 | 컨슈머 강제 종료 | `kubectl delete pod streaming-0` | 5초 내 재생성, 재시작 0회, 유실·중복 0 |
| 2 | DB 일시 다운 | `timescaledb` replicas 0→1 (82초) | DNS 끊김으로 컨테이너 죽음 → k8s 재시작 + 체크포인트 재개로 자동 복구, backlog 끊김없이 추격(89301→92862행, count=distinct 항상 일치) |
| 3 | 브로커 일시 다운 | `kubectl delete pod kafka-0` | 버그 발견(5-2) → 수정 → 재검증 통과(오프셋 정상 증가, 재시작 0회) |
| 4 | 늦게 도착하는 데이터 | 합성 레코드 삽입 + 품질 DAG 트리거 | `detect_late_arrivals` 정확히 1건 탐지, Pushgateway 메트릭 노출 확인 |

## 7. 면접 예상 질문 요지 (자세한 답변은 `docs/interview.md`)

1. 데이터 유실 0을 어떻게 보장/증명했나
2. 왜 exactly-once 대신 at-least-once+멱등을 택했나
3. TimescaleDB vs Lakehouse, 실측 결과는 예상과 어떻게 달랐나
4. dead-letter는 왜 필요한가
5. event_time/ingest_time을 왜 분리하나
6. Airflow DAG 멱등성을 어떻게 검증했나
7. k8s에서 StatefulSet/Deployment를 어떻게 나눴고 streaming은 왜 StatefulSet인가
8. 장애 주입에서 실제로 어떤 버그를 발견했나
9. Python/Java를 어디에 왜 썼나
10. TimescaleDB 인덱스/연속집계 효과를 어떻게 측정했나

## 8. PPTX 구성 제안 (참고용, 강제 아님)

1. 타이틀 + 한 줄 소개
2. 왜 이 프로젝트인가 (문제의식)
3. 전체 아키텍처 다이어그램
4. 기술 스택 한눈에
5. 핵심 설계 결정 3~4개 (유실0/멱등성, Lambda 아키텍처, TimescaleDB vs Lakehouse 반전 사례)
6. **트러블슈팅 하이라이트 2~3개**(5-1, 5-2를 중심으로 — 가설→반증→재진단 흐름을 타임라인/플로우차트로)
7. 실측 벤치마크 수치(표/그래프)
8. 장애 주입 결과 요약(표)
9. 회고/배운 점 (선택)
