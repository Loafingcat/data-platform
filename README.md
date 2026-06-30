# Industrial Timeseries Data Platform

> 산업 시계열 데이터를 수집부터 저장·쿼리까지, 실시간과 배치 양쪽으로 안정적으로 흐르게 만든다.

작성 중 (S6: Airflow 오케스트레이션 완료). 전체 아키텍처, 장애 시나리오 결과는 S11에서 완성한다.

## 현재 상태

- [x] S0. 부트스트랩 — 모노레포 구조, docker-compose 핵심 데이터 계층, Makefile
- [x] S1. 센서 시뮬레이터 + 데이터 계약 — Modbus TCP, 5 Asset/15 (asset,metric) 스트림, pydantic 데이터 계약
- [x] S2. 수집기 + 스키마 검증 + dead-letter — Java/Spring Boot, j2mod, Kafka(readings.raw/dead-letter)
- [x] S3. 실시간 적재 → TimescaleDB — Spark Structured Streaming, 업서트 멱등성, 강제 kill·재시작 복구 증명
- [x] S4. 합성 대량 데이터 + 쿼리 성능 측정 — 907만 건 백필, 연속집계(~10.8배), 인덱스 효과 EXPLAIN 분석
- [x] S5. Lakehouse 배치 경로 — Bronze/Silver/Gold Parquet(MinIO), Polars 정제, DuckDB 집계, OLTP vs OLAP 비교
- [x] S6. Airflow 오케스트레이션 — 일별 DAG, 자동 백필(catchup), 재시도, 멱등성 테스트, docker compose 통합
- [ ] S7~S11 — `platform/docs/decisions.md` 및 `CLAUDE.md` 참고

## 실행

```bash
cp platform/deploy/.env.example platform/deploy/.env   # 필요 시 값 수정
make up      # 전체 스택 기동 (TimescaleDB, Kafka, MinIO, MongoDB, simulator, collector, streaming)
make ps      # 헬스체크 상태 확인
make test    # contracts/simulator/streaming pytest 실행 (uv 필요, 일부는 스택이 떠 있어야 함)
make down    # 종료
```

Java collector만 따로 빌드/테스트: `cd platform/collector && ./gradlew build` (Java 17 필요).

**참고**: `readings` 하이퍼테이블은 timescaledb 컨테이너 최초(빈 볼륨) 기동 시에만 자동
생성된다. 기존 볼륨이 있다면 `docker volume rm industrial-timeseries-platform_timescaledb-data`
로 초기화해야 마이그레이션이 적용된다.

쿼리 성능 벤치마크(대량 백필 + 연속집계/인덱스 전후 비교)는
[platform/docs/benchmarks/s4_query_performance.md](platform/docs/benchmarks/s4_query_performance.md) 참고.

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
 └─ docs/              decisions.md(ADR), benchmarks/
```

설계 원칙과 절대 규칙은 [CLAUDE.md](CLAUDE.md) 참고.
