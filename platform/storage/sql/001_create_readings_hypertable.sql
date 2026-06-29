-- S3: 실시간 적재 대상 하이퍼테이블.
-- 이 파일은 timescaledb 컨테이너의 docker-entrypoint-initdb.d에 마운트되어
-- 최초 기동(빈 데이터 볼륨) 시 한 번 자동 실행된다.

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS readings (
    event_time  TIMESTAMPTZ      NOT NULL,
    ingest_time TIMESTAMPTZ      NOT NULL,
    asset_id    TEXT             NOT NULL,
    asset_type  TEXT             NOT NULL,
    metric      TEXT             NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    unit        TEXT             NOT NULL,
    quality     TEXT             NOT NULL,
    -- 하이퍼테이블의 유니크 제약은 파티션 기준 컬럼(event_time)을 반드시 포함해야 한다.
    -- (event_time, asset_id, metric)이 논리적으로 하나의 계측 레코드를 식별하는 키이므로,
    -- 같은 레코드가 재처리(at-least-once 재전달)돼도 이 제약 + upsert로 중복 적재를 막는다.
    UNIQUE (event_time, asset_id, metric)
);

-- 시간 파티셔닝: 청크 1개 = 1일. 현재 부하 가정(1Hz x 5 설비 x 9 metric ≈ 하루 390만 행)에서
-- 청크 하나가 메모리에 편하게 들어가는 크기로 잡았다. 너무 작으면 청크 수가 폭증해 메타데이터
-- 오버헤드가 커지고, 너무 크면 압축/삭제 같은 청크 단위 운영이 둔해진다.
SELECT create_hypertable(
    'readings', 'event_time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- 대표 쿼리(S4에서 측정할 "특정 설비 기간 집계", "최근값 조회")가 항상 asset_id+metric으로
-- 필터링되므로, 시간 인덱스(하이퍼테이블이 자동 생성)에 더해 이 복합 인덱스를 추가한다.
CREATE INDEX IF NOT EXISTS idx_readings_asset_metric_time
    ON readings (asset_id, metric, event_time DESC);

-- 압축 정책: 7일 지난 청크부터 압축한다. segmentby를 asset_id, metric으로 잡은 이유는
-- 쿼리가 거의 항상 특정 설비/항목으로 필터링되기 때문 — 압축된 청크 안에서도 그 그룹 단위로
-- 빠르게 스캔할 수 있게 해준다. orderby는 event_time DESC (이미 시간순으로 들어오므로
-- 재정렬 비용이 거의 없다).
ALTER TABLE readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'asset_id, metric',
    timescaledb.compress_orderby = 'event_time DESC'
);

SELECT add_compression_policy('readings', INTERVAL '7 days', if_not_exists => TRUE);
