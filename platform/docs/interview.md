# 면접 대비 — 이 프로젝트로 받을 핵심 질문 10개

이 프로젝트를 설명할 때 나올 법한 질문과 답변 포인트를 정리했다. 각 답변은 코드/문서 위치를
같이 적어 실제로 무엇을 가리키는지 바로 확인할 수 있게 했다.

## 1. "데이터 유실 0을 어떻게 보장했고, 어떻게 증명했나요?"

**답변 포인트**: 추측이 아니라 세 군데를 의식적으로 끊었다.
1. collector→Kafka는 프로듀서 ack를 기다린 뒤 다음 레코드로 진행(유효 레코드는 전부 전송,
   위반만 dead-letter로 분리).
2. Kafka→streaming→TimescaleDB는 **at-least-once 전달 + upsert(멱등 적재)** 조합. Spark
   체크포인트는 DB 커밋이 끝난 *뒤*에만 오프셋을 올리므로(처리 후 커밋), 중간에 죽으면
   같은 배치가 재처리되는데 upsert 키 `(event_time, asset_id, metric)`가 자연적인 유일성과
   일치해 중복 적재가 안 일어난다.
3. 배치 재처리는 날짜 파티션 덮어쓰기라 같은 구간을 다시 돌려도 중복이 없다.

증명은 실제로 컨슈머를 `SIGKILL`/`kubectl delete pod`로 죽이고 DB를 일시 다운시켜
유실·중복 0을 행 개수로 확인했다(`platform/streaming/tests/test_recovery.py`, S10
`decisions.md` ADR-0013). "코드 보니까 안전할 것 같다"가 아니라 실제로 깨 보고 확인한 것이
핵심.

## 2. "왜 exactly-once를 쓰지 않고 at-least-once + 멱등 적재를 선택했나요?"

**답변 포인트**: Kafka 트랜잭션 기반 진짜 exactly-once는 구현 복잡도(트랜잭셔널 프로듀서,
read_committed 컨슈머, 2PC류 코디네이션)가 크게 늘어난다. 반면 "두 번 보내도 결과가 같다"는
멱등성만 있으면 효과는 동일하다 — upsert 키가 데이터의 자연키와 일치하기만 하면 된다.
트레이드오프는 그 키 설계가 틀리면(예: value를 키에 안 넣어서 같은 시각에 다른 값이 와도
같은 키로 잡히면) 멱등성 자체가 깨진다는 것 — 키 설계가 곧 정합성의 전제.

## 3. "TimescaleDB와 Lakehouse(Parquet+DuckDB)를 둘 다 둔 이유는? 실측해보니 어땠나요?"

**답변 포인트**: 어느 한쪽도 모든 쿼리 패턴을 못 채운다 — TimescaleDB는 인덱스/연속집계로
최근값·반복 대시보드 쿼리에 강하고, Lakehouse는 인덱스 없이도 컬럼 스캔으로 대규모
장기 분석에 강할 것으로 예상했다. 실제로 8일치(약 9.4M 행) 규모에서 측정해보니
**TimescaleDB가 3개 쿼리(기간 집계/다운샘플링/최근값) 전부 우세**했다 — Q2는 21.5ms(연속집계)
vs 114ms(DuckDB), Q3는 1.9ms vs 77ms. 사전 예상(`넓은 범위 집계는 DuckDB가 경쟁력`)과
달랐던 이유는 데이터 규모: DuckDB가 컬럼 스캔 이점을 살리려면 TimescaleDB 인덱스로 좁혀도
여전히 많은 행을 스캔해야 하는 규모(수개월 이상)가 필요한데, 지금은 TimescaleDB의 청크
pruning+인덱스가 이미 충분히 빨라 DuckDB의 파일 오픈 오버헤드를 못 이겼다. 이게 바로
"측정으로 증명"의 가치 — 추측이 틀렸다는 것 자체가 유의미한 결과(`docs/benchmarks/s5_oltp_vs_olap.md`).

## 4. "스키마가 안 맞는 데이터가 들어오면 어떻게 처리하나요? dead-letter는 왜 필요한가요?"

**답변 포인트**: 조용히 버리면 "데이터가 왜 빈다"를 나중에 디버깅할 방법이 없다. collector
입구에서 데이터 계약(필드/타입/단위)으로 검증하고, 위반 레코드는 별도 Kafka 토픽
(`readings.dead-letter`)으로 격리한 뒤 카운트(메트릭으로 노출, Prometheus가 스크레이프).
운영자가 "지금 dead-letter 비율이 갑자기 늘었다"를 바로 알아챌 수 있게 하는 것이 목적 —
탐지 가능성 자체가 데이터 정합성의 일부라는 관점.

## 5. "이벤트 시각(event_time)과 수집 시각(ingest_time)을 왜 분리해서 저장하나요?"

**답변 포인트**: 둘이 같다고 가정하면 늦게 도착한 데이터(네트워크 지연, 컨슈머 다운 중
밀린 데이터)를 구분할 수 없다. 분리해두면 `ingest_time - event_time` 차이로 지연 도착을
탐지할 수 있고(`data_quality_check` DAG의 `detect_late_arrivals`, 30초 임계값), 순서가
뒤바뀐 데이터도 event_time 기준으로 올바르게 정렬해 분석할 수 있다. 산업 센서 환경에서는
네트워크 단절·재전송이 흔하므로 이 구분이 사후 디버깅의 핵심 단서가 된다.

## 6. "Airflow DAG가 멱등하다는 걸 어떻게 보장하고 검증했나요?"

**답변 포인트**: 각 태스크(Bronze/Silver/Gold)는 대상 날짜 파티션을 **덮어쓰는 방식**으로
쓴다(append가 아님) — 같은 날짜를 두 번 실행해도 파일이 같은 내용으로 교체될 뿐 중복이
쌓이지 않는다. 이걸 "코드 보니 그럴 것 같다"가 아니라 같은 날짜 구간을 의도적으로 두 번
실행해서 행 수가 동일한지 테스트로 검증했다(S6 멱등성 테스트). 백필(catchup)도 같은 원리라
실패한 날짜만 재실행해도 안전하다.

## 7. "Kubernetes에서 StatefulSet과 Deployment를 어떻게 나눴고, streaming은 왜 StatefulSet인가요?"

**답변 포인트**: 영속 데이터나 정체성(identity)이 필요한 컴포넌트(TimescaleDB, Kafka,
MongoDB, MinIO, streaming)는 StatefulSet+PVC, 나머지(api, collector, simulator, airflow,
grafana, prometheus)는 Deployment. `streaming`을 StatefulSet으로 쓴 이유는 **Kafka
파티션 정적 배정** 때문 — Spark Structured Streaming은 체크포인트로 직접 오프셋을 관리해
컨슈머 그룹 리밸런스에 참여하지 않으므로, ordinal(`streaming-0/1/2`)을 파티션 번호에 직접
매핑해야 한다. 이 설계는 Deployment의 비결정적 파드 이름으로는 구현이 안 된다(ADR-0012).

## 8. "장애 주입 테스트에서 실제로 무엇을 발견했나요? 버그가 있었나요?"

**답변 포인트**: 있었다 — "테스트가 다 통과했다"가 아니라 실제로 깨 보면서 두 개의 진짜
버그를 발견했다.
1. **Kafka PVC가 사실상 무용지물이던 버그**: `KAFKA_LOG_DIRS`를 명시적으로 설정하지 않아
   브로커 데이터가 컨테이너의 휘발성 파일시스템에 적재되고 있었다 — PVC를 마운트했는데도
   재시작하면 데이터가 사라지는 상태였다. 브로커 강제 재생성 시나리오를 검증하다가 발견,
   환경변수 수정 후 재검증으로 영속화 확인.
2. **Airflow scheduler OOM 크래시루프**: LocalExecutor가 catchup 백필 중 다수 태스크를
   동시 실행하면서 메모리 경합으로 죽는 버그.
둘 다 "장애를 일으켜서 복구되는지 본다"는 시나리오 자체가 발견한 것 — 평소엔 안 드러나는
문제였다(ADR-0013).

## 9. "Python과 Java를 각각 어디에 왜 썼나요?"

**답변 포인트**: 데이터 인프라 생태계(Spark/Airflow/DuckDB 바인딩)가 Python 중심이라
주축은 Python — 시뮬레이터, 스트리밍 컨슈머(PySpark), 배치(Polars/DuckDB), API(FastAPI),
오케스트레이션(Airflow). collector만 Java/Spring Boot인 이유는 고빈도 폴링(1Hz×15
스트림)과 스키마 검증처럼 "단순하지만 끊기면 안 되는" 입구 컴포넌트에 타입 안정성과
운영 성숙도(Actuator, JVM 운영 도구)가 더 맞다고 판단했기 때문(ADR-0005). 실무에서도
수집 계층은 안정성이 최우선이라 보수적인 스택을 쓰는 경우가 많다는 점을 반영했다.

## 10. "TimescaleDB 쿼리 성능을 어떻게 측정했고, 인덱스/연속집계 효과는 실제로 얼마나 됐나요?"

**답변 포인트**: 907만 건(7일치, 5 Asset × 15 스트림 × 1Hz)을 백필한 뒤 대표 쿼리 3종을
`EXPLAIN ANALYZE`로 실측했다.
- 기간 집계(Q1): 청크 pruning 덕분에 범위가 넓어져도(2.3배) 지연 증가는 완만(~12%) —
  하이퍼테이블의 시간 파티셔닝 효과.
- 다운샘플링(Q2): 연속집계(continuous aggregate)가 미리 계산해두어 181ms→16.8ms,
  **~10.8배** 가속.
- 최근값 조회(Q3): 복합 인덱스 `(asset_id, metric, event_time DESC)`로 `Index Cond`가
  잡힘(인덱스 없으면 `Filter`+`Rows Removed by Filter`로 전체 스캔) — 지금 스트림 수에서는
  체감 차이가 작지만, 스트림 수가 늘어날수록 격차가 벌어지는 구조적 보장.
숫자는 추측이 아니라 실제로 백필하고 측정해 `docs/benchmarks/s4_query_performance.md`에
남겼다 — 그 과정에서 WSL2 디스크 부족으로 원래 목표(30일/~38.9M행)를 7일/~9.07M행으로
줄여야 했던 것도 "대용량을 가정한 설계"가 로컬 환경 한계와 부딪힌 실제 경험으로 같이
설명할 수 있다.
