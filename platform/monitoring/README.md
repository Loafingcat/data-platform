# monitoring

Prometheus 메트릭 수집 설정 + Grafana 대시보드 정의 (S8).

**Grafana 자체는 S7에서 도입했다** — 설비 시계열 시각화가 필요했고, S8(파이프라인
메트릭/데이터 품질) 대시보드도 같은 인스턴스에 추가할 계획이라 인스턴스를 먼저 띄워뒀다
(ADR-0010). **S8에서 Prometheus + Pushgateway를 추가하고 같은 Grafana에 데이터소스/
대시보드 2개를 더했다(ADR-0011).**

- S0에서는 compose에 포함하지 않음 (ADR-0001).

## 구조 (S8 현재)

```
monitoring/
  prometheus/
    prometheus.yml                  # collector/streaming pull + pushgateway 스크레이프
  grafana/
    provisioning/
      datasources/timescaledb.yml   # postgres 데이터소스, uid: TimescaleDB (고정)
      datasources/prometheus.yml    # prometheus 데이터소스, uid: Prometheus (고정)
      dashboards/dashboards.yml     # 대시보드 자동 로딩 provider
    dashboards/
      asset_timeseries.json         # 설비별/메트릭별 시계열 + 최신값 (uid: asset-timeseries-s7)
      pipeline_metrics.json         # 수집 lag/TPS, dead-letter, streaming batch, 컨슈머 지연,
                                     # 배치 태스크 성공률 (uid: pipeline-metrics-s8)
      data_quality.json             # 결측/이상치/지연 도착 발견 건수, 점검 staleness
                                     # (uid: data-quality-s8)
```

데이터소스에 `uid`를 명시적으로 고정한 이유: 비워두면 Grafana가 매 기동마다 임의의 uid를
새로 생성해, 대시보드 JSON에 하드코딩된 datasource 참조가 깨진다.

## 메트릭 노출 방식: pull vs push (ADR-0011)

| 컴포넌트 | 방식 | 엔드포인트 |
|---|---|---|
| collector (Java/Spring) | pull | `collector:8080/actuator/prometheus` |
| streaming (Spark 드라이버) | pull | `streaming:8000/metrics` |
| Airflow 태스크 (`lakehouse_daily`) | push | Pushgateway → `pushgateway:9091` |
| data_quality_check DAG | push | Pushgateway → `pushgateway:9091` |

상시 실행 프로세스(collector/streaming)는 자기 안에 `/metrics`를 띄우고 Prometheus가
끌어간다. 실행되고 끝나는 배치 잡(Airflow 태스크)은 끌어갈 대상이 없어 끝나기 직전에
Pushgateway로 값을 밀어넣고, Prometheus는 Pushgateway 하나만 평소처럼 pull한다.

## 핵심 메트릭

- `collector_readings_total{result="success|dead_letter|poll_failure"}` — `rate()`로 TPS,
  `result="dead_letter"` 합으로 dead-letter 누적 수.
- `collector_last_event_age_seconds` — 마지막 정상 수집 후 경과 시간(수집 lag).
- `streaming_batch_rows_total`, `streaming_batch_duration_seconds` — TimescaleDB 업서트 TPS/지연.
- `streaming_consumer_lag_messages` — Kafka 최신 오프셋 대비 처리 오프셋 차이.
- `batch_task_success` / `batch_task_row_count` / `batch_task_duration_seconds` — 배치 태스크별
  가장 최근 실행 결과. `avg_over_time(batch_task_success[24h])`로 성공률 계산.
- `quality_check_gaps_total` / `quality_check_outliers_total` / `quality_check_late_arrivals_total`
  — `data_quality_check` DAG가 점검마다 발견한 건수.

## 데이터 품질 체크 (탐지 전용, 자동 정정 없음)

`batch.quality_check`가 10분마다 최근 30분 readings를 점검한다(`data_quality_check` DAG):

- **결측 구간:** `(asset_id, metric)` 스트림에서 연속 레코드 간격 > 3초(1초 샘플링 주기의 3배).
- **이상치:** Silver(S5)와 동일한 IQR 1.5x 규칙 (`batch/quality.py`에서 양쪽이 공유).
- **지연 도착:** `ingest_time - event_time` > 30초.

발견하면 로그(`[data-quality]`)와, `QUALITY_ALERT_WEBHOOK_URL`이 설정돼 있으면 웹훅으로도
알린다. **값을 고치거나 행을 지우지 않는다** — Reading은 불변이어야 감사 가능성이 유지되고,
"이상치인지 진짜 설비 고장 신호인지"는 운영자가 판단할 몫이다(ADR-0011 결정 6).

Grafana: http://localhost:3000 (`GRAFANA_ADMIN_USER`/`GRAFANA_ADMIN_PASSWORD`, 기본 admin/admin)
Prometheus: http://localhost:9090 · Pushgateway: http://localhost:9091
