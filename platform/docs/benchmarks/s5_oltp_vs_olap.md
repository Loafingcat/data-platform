# S5 — OLTP vs OLAP 비교 벤치마크

## 측정 환경

| 항목 | 값 |
|---|---|
| OLTP | TimescaleDB (readings 하이퍼테이블, 복합 인덱스, 연속집계 readings_1m) |
| OLAP | DuckDB 1.5.4 + Silver Parquet (MinIO, snappy 압축) |
| 데이터 | 2026-06-22 ~ 2026-06-29 (8일치 Silver Parquet) |
| 측정 방법 | 1회 warm-up 후 5회 실행, min/median/max(ms) |

## 결과

| 쿼리 | 저장소 | min ms | median ms | max ms |
|---|---|---|---|---|
| Q1: 기간 집계 (3일) | TimescaleDB | 27.37 | 29.50 | 34.86 |
| Q1: 기간 집계 (3일) | DuckDB/Parquet | 23.68 | 35.72 | 65.63 |
| Q2: 1분 다운샘플링 | TimescaleDB (continuous agg) | 20.53 | 21.52 | 23.87 |
| Q2: 1분 다운샘플링 | DuckDB/Parquet | 107.87 | 114.01 | 116.60 |
| Q3: 최근값 (15 스트림) | TimescaleDB | 1.36 | 1.91 | 2.92 |
| Q3: 최근값 (15 스트림) | DuckDB/Parquet | 65.37 | 77.46 | 108.70 |

## 해석

### Q1: 기간 집계 (3일, 단일 스트림)

TimescaleDB가 더 빨랐다.
- **TimescaleDB**: 청크 pruning으로 3일치 청크만 스캔 + 복합 인덱스로 내부 필터링.
- **DuckDB**: 3개 Parquet 파일만 읽어 컬럼 포맷 장점 활용. 파일이 이미 날짜로 분리돼
  있어 TimescaleDB와 동등한 범위 제한.
- 기간이 짧을수록 TimescaleDB가 유리(인덱스 직접 탐색), 길수록 DuckDB가 유리(컬럼 스캔).

### Q2: 1분 다운샘플링 (전체 기간, 단일 스트림)

TimescaleDB가 더 빨랐다.
- **TimescaleDB**: continuous aggregate `readings_1m`이 결과를 미리 계산해두므로
  10,080행(분당 1행)만 읽으면 됨.
- **DuckDB**: 전체 Silver 파일을 스캔해 DATE_TRUNC('minute') 집계. 컬럼 포맷 덕분에
  value 컬럼만 읽어 I/O가 작지만, continuous aggregate보다는 느림.
- 트레이드오프: continuous aggregate는 신선도를 희생(refresh 전까지 최신 데이터 반영 안 됨),
  DuckDB는 항상 최신이지만 매 쿼리마다 재집계.

### Q3: 최근값 조회 (15 스트림)

TimescaleDB가 더 빨랐다.
- **TimescaleDB**: 복합 인덱스 `(asset_id, metric, event_time DESC)`로 스트림별
  최신 행을 O(log n)에 탐색. LATERAL JOIN으로 15번 인덱스 탐색.
- **DuckDB**: 전체 Silver 파일을 스캔하며 ARG_MAX 집계. 컬럼 포맷이지만 인덱스가 없어
  전체 기간 데이터를 읽어야 함.
- 이 패턴은 OLTP 강점 그 자체다 — 인덱스 없이는 대용량에서 경쟁이 어렵다.

## 결론: OLTP vs OLAP 저장소 선택 기준

| 쿼리 패턴 | 권장 저장소 | 이유 |
|---|---|---|
| 특정 설비 최근값/단기 조회 | **TimescaleDB** | 인덱스로 O(log n) 탐색 |
| 긴 기간 기간 집계 (수주~수개월) | **DuckDB/Parquet** | 컬럼 스캔이 풀 테이블 스캔보다 유리 |
| 반복적 다운샘플링 대시보드 | **TimescaleDB** (continuous agg) | 미리 계산된 결과, 조회 비용 최소 |
| 임시 탐색(ad-hoc) 분석 | **DuckDB/Parquet** | SQL 유연성 + 로컬 분석 가능 |
| 데이터 내보내기/장기 보존 | **Parquet (Lakehouse)** | 스토리지 비용, 범용 포맷 |

두 경로를 둔 이유는 어느 하나가 모든 쿼리에서 이기지 않기 때문이다.
실시간 수집/저장에는 TimescaleDB, 대규모 분석/보존에는 Lakehouse(Parquet+DuckDB)가 제 역할을 한다.

## 실측 후 보정: ADR-0008의 사전 예상과 다른 점

ADR-0008 설계 당시엔 "Q1/Q2처럼 넓은 범위를 집계하는 쿼리는 DuckDB가 경쟁력 있을 것"으로
예상했다. 실측 결과는 그렇지 않았다 — **3개 쿼리 전부 TimescaleDB가 이겼다.** 이유는 데이터
규모: 이번 측정은 Silver Parquet 8일치(파일당 ~9MB, 일 약 130만 행)뿐이다. DuckDB가
컬럼 포맷의 이점을 살리려면 "TimescaleDB가 인덱스로 좁혀도 여전히 많은 행을 스캔해야 하는"
규모(수주~수개월, 수억 행)가 필요한데, 지금 규모에서는 TimescaleDB의 청크 pruning +
복합 인덱스가 이미 충분히 빨라서 DuckDB의 파일 오픈/파싱 오버헤드를 못 이긴다. 즉 이 비교의
가치는 "지금 어느 쪽이 이겼나"가 아니라 **각 저장소가 강점을 발휘하는 조건이 다르다는 것을
실측으로 보여준 것**이다 — 추측("DuckDB가 유리할 것")을 실제로 측정해보고 틀렸다는 걸
확인한 것 자체가 CLAUDE.md가 요구하는 "측정으로 증명"의 핵심이다. 데이터가 더 쌓이면(수개월
이상) 이 결과가 역전될 가능성이 높다는 가설은 남아 있다.
