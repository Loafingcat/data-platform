# S4 — 쿼리 성능 벤치마크

## 측정 환경

| 항목 | 값 |
|---|---|
| 측정 일시 | 2026-06-29 |
| 호스트 OS | Windows 10 (build 19045) |
| Docker | Docker Desktop 4.74.0, Docker Engine 29.4.3 |
| Docker 리소스 할당 | 16 CPU, ~15.6GB RAM (`docker info` 기준) |
| DB | TimescaleDB 컨테이너 1개, 별도 CPU/메모리 제한 없음(위 풀 공유) |
| PostgreSQL | 16.14 |
| TimescaleDB extension | 2.28.1 |
| 데이터 규모 | **9,072,000행**, 7일치(1Hz), 5 Asset × 15 (asset,metric) 스트림 |
| 하이퍼테이블 크기 | 1,801 MB (압축 전, 8개 daily 청크) |
| 측정 방법 | 1회 warm-up 후 5회(Q2 raw는 3회) 실행, min/median/max(ms) 기록 |

**규모 관련 메모:** 원래 목표는 30일치(~3,890만 건)였다. 실제로 적재를 진행하던 중
약 2,000만 건 지점에서 호스트 디스크(C: 드라이브)가 97%까지 차 있던 상태와 맞물려
Docker Desktop의 백엔드(WSL2 VM)가 응답을 멈추는 장애가 발생했다. 이번 세션에서 반복한
대량 이미지 빌드가 쌓아둔 Docker 빌드 캐시(~18GB)를 정리해 컨테이너 내부 공간은 회수했지만,
WSL2의 가상 디스크(.vhdx)는 한 번 커진 뒤 자동으로 줄지 않아 호스트 여유 공간 자체는
그대로 7.4GB였다. 그래서 백필 규모를 7일(~907만 건)로 낮춰 안전 마진을 두고 진행했다 —
"수백만 건" 요구는 충분히 만족하면서, 이번 장애 자체가 절대 규칙 6(대용량 가정)을 몸으로
보여준 사례이기도 하다.

## 대표 쿼리 3종과 결과

### Q1. 특정 설비의 기간 집계 — 청크 프루닝(chunk pruning) 효과

```sql
SELECT asset_id, metric, AVG(value), MIN(value), MAX(value), COUNT(*)
FROM readings
WHERE asset_id = 'motor-01' AND metric = 'temperature'
  AND event_time >= <기준시각> - INTERVAL '3 days'   -- 또는 시간 필터 없음(7일 전체)
GROUP BY asset_id, metric;
```

| 시나리오 | min | median | max |
|---|---|---|---|
| 3일 범위 (8개 청크 중 일부만 스캔) | 80.81 ms | 81.74 ms | 82.55 ms |
| 7일 전체 범위 (모든 청크 스캔) | 89.47 ms | 91.12 ms | 106.05 ms |

**해석:** 시간 범위를 좁히면 TimescaleDB가 자동으로 관련 없는 청크를 건너뛴다
(constraint exclusion). 3일→7일로 스캔 범위가 약 2.3배 늘었는데 지연은 약 12%만
늘었다 — 청크 단위 I/O가 이미 효율적이고, 이 쿼리는 단일 (asset_id, metric) 필터가
강해서 각 청크 내부에서도 인덱스로 빠르게 걸러지기 때문이다(아래 Q3 인덱스가 여기서도
같이 작동한다). 범위가 훨씬 커지면(수십~수백 일) 청크 수에 비례해 격차가 더 벌어질 것으로
예상한다.

### Q2. 1초 → 1분 다운샘플링 — 연속집계(continuous aggregate) 적용 전/후

```sql
-- 적용 전: 원본에서 직접
SELECT time_bucket('1 minute', event_time) AS bucket, AVG(value)
FROM readings
WHERE asset_id = 'motor-01' AND metric = 'temperature'
GROUP BY bucket ORDER BY bucket;

-- 적용 후: continuous aggregate 조회
SELECT bucket, avg_value FROM readings_1m
WHERE asset_id = 'motor-01' AND metric = 'temperature'
ORDER BY bucket;
```

| 시나리오 | min | median | max |
|---|---|---|---|
| 연속집계 없음 (원본 604,800행 직접 GROUP BY) | 180.48 ms | 181.11 ms | 182.55 ms |
| 연속집계 적용 (`readings_1m` 조회, 10,080행) | 16.60 ms | 16.82 ms | 17.92 ms |

**해석: 약 10.8배 빠르다.** 원본 쿼리는 매번 60만 행을 읽어 1분 단위로 재집계하지만,
연속집계는 백그라운드에서 이미 계산해둔 결과(분당 1행, 총 10,080행)를 그대로 읽기만
한다. "다운샘플링은 쓰기 시점이 아니라 조회 시점마다 매번 다시 계산할 필요 없다"는
TimescaleDB 연속집계의 핵심 가치를 그대로 보여주는 결과. 트레이드오프는 신선도 —
`refresh_continuous_aggregate`(또는 정책)가 돌기 전까지는 최신 데이터가 연속집계에
안 보일 수 있다(이 벤치마크에서는 측정 전 수동으로 한 번 refresh했다).

### Q3. 설비별 최근값 조회 — 인덱스 적용 전/후

```sql
SELECT v.asset_id, v.metric, r.value, r.event_time
FROM (VALUES ...15개 (asset_id, metric)...) AS v(asset_id, metric)
CROSS JOIN LATERAL (
    SELECT value, event_time FROM readings r
    WHERE r.asset_id = v.asset_id AND r.metric = v.metric
    ORDER BY event_time DESC LIMIT 1
) r;
```

| 시나리오 (15개 스트림 전체) | min | median | max |
|---|---|---|---|
| 인덱스 없음 | 1.09 ms | 1.14 ms | 1.19 ms |
| 인덱스 적용 (`asset_id, metric, event_time DESC`) | 1.16 ms | 1.28 ms | 1.88 ms |

**지연 시간만 보면 거의 차이가 없다 — 그런데 왜?** `EXPLAIN (ANALYZE, BUFFERS)`로 단일
스트림 쿼리를 까보면 이유가 드러난다:

```
[인덱스 없음]
  Index Scan using ..._readings_event_time_idx on _hyper_1_46_chunk
  Filter: ((asset_id = 'motor-01') AND (metric = 'temperature'))
  Rows Removed by Filter: 7

[인덱스 적용]
  Index Scan using ..._idx_readings_asset_metric_time on _hyper_1_46_chunk
  Index Cond: ((asset_id = 'motor-01') AND (metric = 'temperature'))
  (Rows Removed by Filter 없음)
```

인덱스가 없으면 시간 인덱스를 거꾸로 훑다가 조건에 안 맞는 행을 "Filter"로 버리고,
있으면 정확히 그 조건으로 바로 진입(`Index Cond`)한다. 이번 데이터셋은 **5개 설비·
15개 스트림이 정확히 같은 1Hz 주기로 동시에 끝나도록 합성**돼서, 버려야 할 행이 최대
14개뿐이라 차이가 ms 단위에서 안 보인다. 하지만 이 "버려지는 행 수"는 **스트림(설비) 수에
비례**한다 — 설비가 수천 대로 늘어나면 인덱스 없이는 최근값 하나를 찾기 위해 수천 행을
훑어야 하고, 인덱스가 있으면 여전히 O(1)에 가깝다. 즉 지금 규모에서는 차이가 작지만,
이 인덱스가 보장하는 건 "스트림 수가 늘어나도 성능이 떨어지지 않는다"는 확장성이다.

## 결론

| 최적화 | 효과 있었나 | 왜 |
|---|---|---|
| 시간 파티셔닝(청크) + 범위 필터 | 있음(완만) | 청크 단위 constraint exclusion으로 무관한 데이터를 안 읽음. 범위가 커질수록 효과가 커질 것 |
| 연속집계(continuous aggregate) | **컸음 (~10.8배)** | 다운샘플링 결과를 미리 계산해두고 조회 시점엔 훨씬 작은 결과 집합만 읽음 |
| (asset_id, metric, event_time DESC) 인덱스 | 지연엔 미미, 플랜엔 명확 | 이 데이터셋은 스트림 수가 적어 인덱스 없이도 버려지는 행이 적음. 실제로는 스트림 수에 비례해 인덱스 효과가 커지는 확장성 보장용 |

가장 비용 대비 효과가 컸던 최적화는 **연속집계**였다 — 다운샘플링은 사용자가 대시보드를
열 때마다 반복되는 쿼리 패턴이라, 매번 원본을 다시 집계하는 비용을 한 번의 백그라운드
계산으로 옮기는 효과가 가장 직접적으로 드러났다.
