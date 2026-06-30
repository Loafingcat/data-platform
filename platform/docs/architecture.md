# 아키텍처 & 데이터 흐름

이 문서는 산업 시계열 데이터가 **수집 → 스트리밍/배치 → 저장 → 쿼리 → 운영** 전 구간을
어떻게 흐르는지 보여준다. 코드 위치는 [구조](../README.md#구조) 참고.

## 전체 아키텍처

```mermaid
flowchart LR
    subgraph 수집
        SIM["simulator<br/>(Modbus TCP, pymodbus)<br/>5 Asset × 15 stream, 1Hz"]
        COL["collector<br/>(Java/Spring Boot)<br/>데이터 계약 검증"]
        SIM -- Modbus TCP --> COL
    end

    subgraph 메시징
        KRAW["Kafka<br/>readings.raw<br/>(3 partition)"]
        KDLQ["Kafka<br/>readings.dead-letter"]
    end
    COL -- "유효 레코드" --> KRAW
    COL -- "스키마 위반" --> KDLQ

    subgraph 실시간 경로
        SPARK["streaming<br/>(Spark Structured Streaming)<br/>checkpoint 기반 at-least-once"]
    end
    KRAW --> SPARK

    subgraph 저장
        TSDB[("TimescaleDB<br/>readings 하이퍼테이블<br/>+ readings_1m 연속집계")]
        MINIO[("MinIO (S3 호환)<br/>Bronze/Silver/Gold Parquet")]
    end
    SPARK -- "upsert (idempotent)" --> TSDB

    subgraph 배치 경로
        AF["Airflow<br/>lakehouse_daily DAG"]
        BATCH["batch<br/>(Polars 정제 + DuckDB 집계)"]
        AF --> BATCH
    end
    TSDB -- "일별 배치 읽기" --> BATCH
    BATCH -- "파티션 덮어쓰기 (idempotent)" --> MINIO

    subgraph 품질
        AFQ["Airflow<br/>data_quality_check DAG<br/>(10분 주기)"]
    end
    TSDB -- "결측/이상치/지연 탐지" --> AFQ

    subgraph 서빙
        API["api<br/>(FastAPI)<br/>키셋 페이지네이션, 다운샘플링"]
        GRAF["Grafana<br/>설비 대시보드"]
    end
    TSDB --> API
    MINIO -- "DuckDB httpfs" --> API
    API --> GRAF
    TSDB --> GRAF

    subgraph 운영
        PROM["Prometheus"]
        PGW["Pushgateway"]
    end
    COL -. "pull metrics" .-> PROM
    SPARK -. "pull metrics" .-> PROM
    AF -. "push (배치 건수/소요시간)" .-> PGW
    AFQ -. "push (품질 지표)" .-> PGW
    PGW -. scrape .-> PROM
    PROM --> GRAF
```

## 단계별 설명

### 1. 수집 (simulator → collector)

`simulator`는 5개 Asset(전력계 2, 모터 2, 컨베이어 1)에 대해 1Hz로 측정값을 생성하고
Modbus TCP 레지스터로 노출한다. 정수 레지스터 ×10/×100 단위 변환, 노이즈, 의도적 이상치를
포함해 실제 산업 설비의 데이터 특성을 흉내낸다.

`collector`(Java/Spring Boot)는 Modbus를 폴링해 읽은 즉시 **데이터 계약**(필드/타입/단위)으로
검증한다. 유효한 레코드는 `event_time`(설비가 값을 만든 시각)과 `ingest_time`(collector가
읽은 시각)을 분리해 `readings.raw`로 보내고, 검증 실패 레코드는 조용히 버리지 않고
`readings.dead-letter`로 격리한 뒤 카운트한다(CLAUDE.md 절대 규칙 2).

### 2. 실시간 경로 (Kafka → Spark → TimescaleDB)

`streaming`(Spark Structured Streaming)이 `readings.raw`를 소비해 TimescaleDB
`readings` 하이퍼테이블에 **upsert**로 적재한다. 체크포인트가 처리한 오프셋을 기억하고,
upsert 키(`event_time, asset_id, metric`)가 멱등성을 보장하므로 컨슈머가 죽었다 재시작해도
유실·중복이 없다(S3/S10에서 강제 kill로 실측 검증, 아래 "유실 0 보장" 참고).

### 3. 배치 경로 (TimescaleDB → Lakehouse)

`Airflow`의 `lakehouse_daily` DAG가 일 단위로 TimescaleDB를 읽어 Parquet으로 떨어뜨린다
(Bronze) → Polars로 IQR 이상치·수집 지연 플래그를 붙여 정제(Silver) → DuckDB가 MinIO의
Silver를 직접 쿼리(httpfs)해 일별 통계로 집계(Gold). 모든 단계는 날짜 파티션을
**덮어쓰는 방식**이라 같은 구간을 재실행해도 중복이 없다(CLAUDE.md 절대 규칙 4).

### 4. 서빙 (TimescaleDB/Lakehouse → API/대시보드)

`api`(FastAPI)는 최근값·기간 조회는 TimescaleDB에서, 대규모 기간 분석은 DuckDB로 Lakehouse를
직접 쿼리해서 응답한다 — 어느 저장소를 쓸지는 쿼리 패턴에 달려 있다(아래 트레이드오프 참고).
응답은 키셋 페이지네이션과 자동 다운샘플링(nice interval)을 적용한다. Grafana는 TimescaleDB와
Prometheus 양쪽을 데이터 소스로 설비 시계열/파이프라인 대시보드를 보여준다.

### 5. 운영 (모니터링 + 데이터 품질)

`collector`/`streaming`은 Prometheus가 직접 pull로 스크레이프(수집 lag, 처리량, dead-letter
수)하고, `Airflow` 배치 잡과 `data_quality_check`(10분 주기 결측/이상치/지연 도착 탐지)는
실행이 끝나면 사라지는 단발성 작업이라 Pushgateway에 push한 뒤 Prometheus가 다시 가져간다.
품질 체크는 **탐지에 집중하고 자동 정정하지 않는다**(ADR-0011) — 잘못된 자동 보정이 더 큰
정합성 문제를 만들 수 있어서다.

## 유실 0 보장을 어떻게 설계했는가

이 프로젝트의 핵심 주장이다. 유실 가능 지점을 의식적으로 끊은 지점은 세 곳이다.

1. **collector → Kafka**: 스키마 검증 실패만 dead-letter로 분리할 뿐, 검증을 통과한 레코드는
   전부 Kafka로 보낸다. Kafka 프로듀서 ack를 기다린 뒤 다음 레코드로 넘어간다.
2. **Kafka → streaming → TimescaleDB**: Spark의 체크포인트는 **DB에 실제로 적재 완료된 이후에만**
   오프셋을 커밋한다(처리 후 커밋 — at-least-once). 적재 자체는 `(event_time, asset_id, metric)`
   기본키 충돌 시 덮어쓰는 **upsert**라, 같은 레코드가 두 번 들어와도 결과는 한 번 적재한 것과
   같다 → at-least-once 전달 + 멱등 적재 = 사실상 exactly-once 효과.
3. **배치 재처리**: 같은 날짜 파티션을 다시 실행해도 파일을 덮어쓰므로 중복이 없다.

S3와 S10에서 컨슈머를 실제로 강제 종료(`SIGKILL`/`kubectl delete pod`)하고 DB를 일시
다운시켜 이 설계가 실제로 유실 0으로 복구되는지 증명했다. 자세한 시나리오와 수치는
[`docs/decisions.md`](decisions.md) ADR-0006(체크포인트/upsert 설계)과 ADR-0013(S10 장애
주입 4종) 참고.

## 시계열DB(TimescaleDB) vs Lakehouse(Parquet+DuckDB)

| | TimescaleDB (OLTP) | Lakehouse (OLAP) |
|---|---|---|
| 강점 | 최근값/단기 조회 (인덱스), 반복 대시보드 쿼리 (연속집계) | 장기 보존, 대규모 컬럼 스캔, 임시 분석 |
| 약점 | 장기 데이터를 행 단위로 들고 있으면 비용↑ | 인덱스 없음 → 좁은 필터에서도 전체 스캔 |
| 실측 | [`docs/benchmarks/s4_query_performance.md`](benchmarks/s4_query_performance.md) | [`docs/benchmarks/s5_oltp_vs_olap.md`](benchmarks/s5_oltp_vs_olap.md) |

두 경로를 같이 두는 이유와 실측 결과의 해석은 위 두 벤치마크 문서와
`decisions.md` ADR-0008에 자세히 풀어뒀다 — 요약하면 "실시간 수집/소량 조회는 TimescaleDB,
대규모 분석/보존은 Lakehouse"이고, 측정 규모(8일치)에서는 TimescaleDB가 전 쿼리에서 더
빨랐다(예상과 다른 실측 결과 — 데이터 규모가 작아 DuckDB의 컬럼 스캔 이점이 아직 안
드러난 것으로 해석, 벤치마크 문서 하단 참고).

## 실시간 vs 배치, 두 경로를 둔 이유

실시간 경로(Kafka→Spark→TimescaleDB)만 두면 "지금 값이 뭔가"는 빠르지만, 장기 보존·대규모
재분석에는 비효율적이다(행 기반 저장, 인덱스 비용). 배치 경로(TimescaleDB→Parquet→DuckDB)만
두면 신선도가 떨어진다(최소 일 단위 지연). 산업 현장의 실제 요구 — "지금 이상 징후를 보면서
동시에 지난 분기 추세도 분석하고 싶다" — 는 한 경로로 못 채운다. Lambda 아키텍처(실시간 +
배치 이중 경로)를 선택한 이유다(ADR-0008).

## at-least-once vs exactly-once

Kafka 컨슈머 단에서 진짜 exactly-once(트랜잭션 기반)는 구현 복잡도가 크게 늘고, 이 프로젝트
규모에서는 그 복잡도를 감당할 이유가 약하다. 대신 **at-least-once 전달 + 멱등 적재(upsert)**
조합으로 같은 효과를 더 단순하게 얻는다 — "두 번 보내도 결과가 같다"는 멱등성이 있으면
"정확히 한 번 보낸다"는 강한 보장이 굳이 필요 없다. 트레이드오프는 upsert 키 설계(시간+설비+
계측 항목)가 데이터의 자연적인 유일성과 정확히 일치해야 한다는 것 — 이 키가 틀리면 멱등성
자체가 깨진다.

## Python과 Java를 각각 어디에 왜 썼는가

- **Python (주축)**: 시뮬레이터, 스트리밍 컨슈머(PySpark), 배치(Polars/DuckDB), API(FastAPI),
  오케스트레이션(Airflow), 모니터링 스크립트. 데이터 인프라 생태계(Spark/Airflow/DuckDB
  바인딩)가 Python 중심이라 자연스러운 선택.
- **Java/Spring Boot (collector)**: 고빈도 폴링(Modbus, 1Hz × 15 스트림)과 스키마 검증처럼
  "단순하지만 끊기면 안 되는" 입구 컴포넌트에 Java/Spring의 타입 안정성과 운영 성숙도
  (Spring Boot Actuator, 풍부한 JVM 운영 도구)가 맞다고 판단했다(ADR-0005). 또한 채용
  공고가 요구하는 "Python+Java 둘 다 다룬다"를 가장 자연스럽게 보여줄 수 있는 지점이기도 했다.

## Kubernetes 배포 토폴로지

| 배포 단위 | 대상 | 이유 |
|---|---|---|
| StatefulSet + PVC | timescaledb, kafka, mongodb, minio, streaming | 영속 데이터 또는 정체성(파티션 배정, 체크포인트)이 필요 |
| Deployment | api, collector, simulator, airflow-webserver/scheduler, grafana, prometheus | 요청마다 새로 계산되고 정체성이 불필요 — 수평 확장이 단순 |

`streaming`은 Kafka 컨슈머 그룹 리밸런스 대신 **파티션 정적 배정**(`streaming-0/1/2`가 각각
파티션 0/1/2를 전담)으로 수평 확장을 구현했다 — Spark Structured Streaming이 체크포인트로
오프셋을 관리해 컨슈머 그룹 리밸런스에 참여하지 않기 때문이다. 자세한 설계는 ADR-0012 참고.

## 장애 주입/복구 결과 요약

S10에서 4가지 장애를 실제로 일으키고 유실 0 복구를 증명했다 — 컨슈머 강제 종료, DB 일시
다운, 브로커 일시 다운(+ 그 과정에서 발견한 실제 PVC 버그), 늦게 도착하는 데이터 탐지.
전체 시나리오와 수치는 [`docs/decisions.md`](decisions.md) ADR-0013, 요약은
[README](../README.md)의 S10 항목 참고.
