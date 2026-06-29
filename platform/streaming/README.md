# streaming

Kafka `readings.raw` → TimescaleDB `readings` 하이퍼테이블로 적재하는 Spark Structured
Streaming 잡. at-least-once + 멱등 업서트로 유실 0·중복 0을 보장한다.

**구현 단계: S3 (완료)** — 엔진은 Spark Structured Streaming (ADR-0006 참고:
`../docs/decisions.md`). 사용자가 이미 접해본 도구이고, `foreachBatch` + JDBC upsert가
정석 패턴이라 Flink 대신 선택.

## 핵심 설계: 오프셋 커밋 시점

Spark Structured Streaming은 Kafka 컨슈머 그룹 커밋이 아니라 **체크포인트 디렉터리**에
처리한 오프셋 구간을 기록한다. 이 커밋은 `foreachBatch` 콜백이 **성공적으로 반환된 뒤**
(= TimescaleDB 쓰기가 끝난 뒤) 일어난다.

```
Kafka에서 배치 읽음 → TimescaleDB에 upsert(커밋) → [이 사이에 죽으면?] → 체크포인트 갱신
```

- **쓰기 전에 커밋했다면:** 커밋 후 쓰기가 실패하면 그 구간은 영구히 유실된다 — 그래서 이 순서는 쓰지 않는다.
- **쓰기 후에 커밋(현재 설계):** 쓰기 중/직후 죽으면 체크포인트가 갱신되지 않은 채 남고,
  재시작 시 Spark가 **같은 오프셋 구간을 다시 읽어 같은 배치를 재처리**한다. 업서트 키
  `(event_time, asset_id, metric)` + `ON CONFLICT DO UPDATE`라 중복 없이 안전하게 끝난다.

`value`/`unit`/`quality`는 충돌 시 최신 값으로 갱신하지만 **`ingest_time`은 갱신하지 않는다** —
재처리 시각이 아니라 최초 수집 시각이 보존되어야 지연 분석이 의미를 가진다.

## 유실 0 / 멱등 증명 (이 단계의 하이라이트)

`write_partition()`은 TimescaleDB 커밋 직후, 체크포인트가 갱신되기 *전* 시점에
`BATCH_ARTIFICIAL_DELAY_SECONDS`(기본 2초, docker-compose에서 설정)만큼 멈추고
`[recovery-window] committed N rows, checkpoint not yet advanced`를 로그에 남긴다.

`streaming/tests/test_recovery.py`는 이 로그 줄을 실시간으로 watch해서, 그 순간
**컨테이너를 SIGKILL**한다 — "데이터는 이미 적재됐지만 오프셋은 아직 안 올라간" 상태를
정확히 재현하는 것. 그다음 컨테이너를 재시작하고, 최종적으로 보낸 고유 레코드 수(20개)와
DB에 적재된 행 수·distinct 값 수가 정확히 일치하는지 확인한다 — 유실도 중복도 없어야 통과.

```bash
# 사전조건: 스택이 떠 있어야 한다(이 테스트는 빌드를 책임지지 않음)
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --build timescaledb kafka streaming

cd platform
uv run --no-editable pytest streaming/tests/test_recovery.py -v -s
```

Docker가 없거나 `platform-streaming` 컨테이너가 안 떠 있으면 이 테스트는 (실패가 아니라)
skip된다.

## 데이터베이스 스키마

`platform/storage/sql/001_create_readings_hypertable.sql` — 하이퍼테이블(청크 1일),
`(event_time, asset_id, metric)` 유니크 제약, `(asset_id, metric, event_time DESC)` 인덱스,
7일 지난 청크부터 압축(`segmentby='asset_id, metric'`). TimescaleDB 컨테이너의
`docker-entrypoint-initdb.d`에 마운트되어 **최초(빈 볼륨) 기동 시에만** 자동 실행된다 —
이미 데이터 볼륨이 있다면 `docker volume rm <project>_timescaledb-data`로 초기화해야
마이그레이션이 다시 적용된다.

## 실행

```bash
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --build streaming
docker logs -f platform-streaming
```

확인:

```bash
docker exec platform-timescaledb psql -U platform -d platform \
  -c "SELECT * FROM readings ORDER BY event_time DESC LIMIT 5;"
```

## 로컬(비-Docker) 실행은 지원하지 않음

이 머신에서는 pyspark의 체크포인트 파일 매니저가 Windows에 `winutils.exe`/Hadoop 네이티브
라이브러리가 없으면 `UnsatisfiedLinkError`로 죽는다(`NativeIO$Windows.access0`). 서명되지
않은 바이너리를 받아 PATH에 거는 대신, 이 잡은 항상 Linux 컨테이너(Dockerfile)로 돌리는
것을 기본 실행 방법으로 삼았다 — 실제 배포 환경과도 일치한다.
