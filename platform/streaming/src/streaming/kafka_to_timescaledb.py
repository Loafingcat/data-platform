"""Kafka readings.raw -> TimescaleDB readings 하이퍼테이블 (S3).

오프셋 커밋 시점 설계 (ADR-0006): Spark Structured Streaming은 Kafka 컨슈머 그룹 커밋이 아니라
체크포인트 디렉터리에 처리한 오프셋 구간을 기록한다. 이 커밋은 foreachBatch 콜백이 *성공적으로
반환된 뒤*(= TimescaleDB 쓰기가 끝난 뒤) 일어난다. 그래서 쓰기 중간에 프로세스가 죽으면 체크포인트가
갱신되지 않은 채로 남고, 재시작 시 Spark는 같은 오프셋 구간을 다시 읽어 같은 배치를 재처리한다 —
멱등 업서트(ON CONFLICT)라 중복 없이 안전하게 끝난다. 이게 유실 0 + 멱등을 동시에 만족시키는 핵심이다.
"""

import json
import os
import time

import psycopg2
from kafka import KafkaConsumer
from kafka.structs import TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# S8: streaming은 상시 실행되는 드라이버 프로세스라 collector와 마찬가지로 pull 방식이
# 자연스럽다 — start_http_server로 이 프로세스 안에 /metrics를 직접 띄운다.
BATCH_ROWS = Counter(
    "streaming_batch_rows_total", "TimescaleDB에 업서트한 행 수(누적, foreachBatch당 증가분)"
)
BATCH_DURATION = Histogram(
    "streaming_batch_duration_seconds", "한 micro-batch를 커밋하는 데 걸린 시간(초)"
)
CONSUMER_LAG = Gauge(
    "streaming_consumer_lag_messages",
    "Kafka 토픽의 최신 오프셋과 이 스트리밍 쿼리가 처리한 오프셋의 차이(파티션 합, 메시지 수)",
)

READING_SCHEMA = StructType([
    StructField("assetId", StringType(), nullable=False),
    StructField("assetType", StringType(), nullable=False),
    StructField("metric", StringType(), nullable=False),
    StructField("value", DoubleType(), nullable=False),
    StructField("unit", StringType(), nullable=False),
    StructField("eventTime", StringType(), nullable=False),
    StructField("ingestTime", StringType(), nullable=False),
    StructField("quality", StringType(), nullable=False),
])

UPSERT_SQL = """
    INSERT INTO readings (event_time, ingest_time, asset_id, asset_type, metric, value, unit, quality)
    VALUES %s
    ON CONFLICT (event_time, asset_id, metric) DO UPDATE SET
        value = EXCLUDED.value,
        unit = EXCLUDED.unit,
        quality = EXCLUDED.quality
"""
# ingest_time은 의도적으로 SET에서 빠져있다 — 재처리돼도 "최초 수집 시각"을 보존한다 (ADR-0006).


def jdbc_dsn() -> dict:
    return dict(
        host=os.environ.get("TIMESCALEDB_HOST", "localhost"),
        port=int(os.environ.get("TIMESCALEDB_PORT", "5432")),
        dbname=os.environ.get("TIMESCALEDB_DB", "platform"),
        user=os.environ.get("TIMESCALEDB_USER", "platform"),
        password=os.environ.get("TIMESCALEDB_PASSWORD", "platform"),
    )


def write_partition(rows, rows_acc=None) -> None:
    rows = list(rows)
    if not rows:
        return

    values = [
        (r.eventTime, r.ingestTime, r.assetId, r.assetType, r.metric, r.value, r.unit, r.quality)
        for r in rows
    ]
    conn = psycopg2.connect(**jdbc_dsn())
    try:
        with conn.cursor() as cur:
            execute_values(cur, UPSERT_SQL, values)
        conn.commit()
        print(f"[recovery-window] committed {len(values)} rows, checkpoint not yet advanced", flush=True)
        # foreachPartition은 (로컬 모드에서도) 별도 Python worker 프로세스에서 실행돼 드라이버의
        # prometheus_client 레지스트리와 메모리를 공유하지 않는다 — 여기서 직접 Counter.inc()를
        # 해도 드라이버가 띄운 /metrics에는 반영되지 않는다. Spark Accumulator는 worker에서의
        # 갱신을 드라이버로 안전하게 합산해주는 정식 메커니즘이라 이걸 통해 행 수를 드라이버로
        # 가져온 뒤(foreach_batch), 거기서 Counter를 올린다.
        if rows_acc is not None:
            rows_acc.add(len(values))

        # 테스트 전용 훅: DB 커밋이 끝난 *뒤*, foreachBatch가 반환되어 체크포인트가
        # 갱신되기 *전* 시점에 일부러 머문다. 이 창에서 프로세스를 kill하면 "데이터는 이미
        # 적재됐지만 오프셋은 아직 커밋되지 않은" 상태를 재현할 수 있다 — 재시작하면 같은
        # 배치를 재처리하는데, 업서트라 중복 없이 안전하게 끝나는지가 이 단계의 핵심 증명이다.
        # 위 로그 줄이 찍히는 순간을 watch해서 그때 kill하면 이 창을 정확히 잡을 수 있다.
        delay = float(os.environ.get("BATCH_ARTIFICIAL_DELAY_SECONDS", "0"))
        if delay:
            time.sleep(delay)
    finally:
        conn.close()


def make_foreach_batch(spark: SparkSession):
    rows_acc = spark.sparkContext.accumulator(0)
    total_seen = 0

    def foreach_batch(batch_df, batch_id):  # noqa: ARG001 - batch_id required by Spark API
        nonlocal total_seen
        t0 = time.time()
        batch_df.foreachPartition(lambda rows: write_partition(rows, rows_acc))
        duration = time.time() - t0

        batch_rows = rows_acc.value - total_seen
        total_seen = rows_acc.value
        if batch_rows:
            BATCH_ROWS.inc(batch_rows)
        BATCH_DURATION.observe(duration)

    return foreach_batch


def assigned_partitions() -> list[int] | None:
    """이 인스턴스가 담당할 Kafka 파티션 번호. 미설정이면 None(= 토픽 전체 구독, 기존 동작/
    docker-compose 단일 인스턴스 기본값).

    S9: ROADMAP은 "컨슈머 Deployment의 수평 확장"을 요구하지만, 이 잡은 Kafka 컨슈머 그룹
    리밸런스가 아니라 Spark 체크포인트로 오프셋을 관리한다(ADR-0006) — 그래서 단순히
    replicas를 늘리는 것만으로는 파티션이 자동으로 나뉘지 않는다(같은 그룹으로 묶이지
    않으므로 모든 replica가 토픽 전체를 중복으로 읽거나, 체크포인트를 공유하면 충돌한다).
    대신 인스턴스마다 고정된 파티션 부분집합을 정적으로 배정해 진짜로 일을 나눈다.
    K8s StatefulSet의 pod 이름(예: platform-streaming-0/1/2)에서 끝자리 ordinal을 그대로
    파티션 번호로 쓴다 — replica 수와 파티션 수를 1:1로 맞추는 게 전제.
    """
    explicit = os.environ.get("KAFKA_ASSIGNED_PARTITIONS")
    if explicit:
        return [int(p) for p in explicit.split(",") if p.strip() != ""]

    pod_name = os.environ.get("POD_NAME", "")
    suffix = pod_name.rsplit("-", 1)[-1] if "-" in pod_name else ""
    if suffix.isdigit():
        return [int(suffix)]

    return None


def build_query(spark: SparkSession):
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = os.environ.get("KAFKA_TOPIC", "readings.raw")
    checkpoint_location = os.environ.get(
        "CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/kafka_to_timescaledb"
    )
    trigger_seconds = int(os.environ.get("TRIGGER_INTERVAL_SECONDS", "2"))

    partitions = assigned_partitions()
    reader = spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap_servers)
    if partitions is not None:
        reader = reader.option("assign", json.dumps({topic: partitions}))
        # 파티션 부분집합마다 체크포인트를 분리해야 한다 — 안 그러면 같은 체크포인트
        # 디렉터리를 여러 replica가 동시에 쓰면서 깨진다.
        suffix = "-".join(str(p) for p in partitions)
        checkpoint_location = f"{checkpoint_location.rstrip('/')}/partition-{suffix}"
    else:
        reader = reader.option("subscribe", topic)

    raw = reader.option("startingOffsets", "earliest").load()

    parsed = raw.select(
        from_json(col("value").cast("string"), READING_SCHEMA).alias("reading")
    ).select("reading.*")

    return (
        parsed.writeStream.foreachBatch(make_foreach_batch(spark))
        .option("checkpointLocation", checkpoint_location)
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )


class ConsumerLagListener(StreamingQueryListener):
    """매 micro-batch 진행 이벤트에서 Kafka 최신 오프셋 대비 처리 오프셋 지연을 측정한다.

    ADR-0006: 이 스트리밍 잡은 Kafka 컨슈머 그룹 커밋이 아니라 Spark 체크포인트로 오프셋을
    관리한다. 그래서 "컨슈머 오프셋 지연"이라는 Kafka 본연의 개념을 그대로 읽어올 그룹이
    없다 — 대신 매 배치 진행 이벤트가 보고하는 endOffset(이 배치가 처리한 마지막 오프셋)을
    브로커의 최신 오프셋과 직접 비교해 "지금 처리한 지점이 토픽 끝에서 얼마나 떨어져
    있는가"를 같은 의미로 계산한다.
    """

    def __init__(self, bootstrap_servers: str, topic: str):
        self._topic = topic
        self._consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers)

    def onQueryStarted(self, event) -> None:  # noqa: N802 - Spark listener API
        pass

    def onQueryIdle(self, event) -> None:  # noqa: N802 - Spark listener API
        pass

    def onQueryTerminated(self, event) -> None:  # noqa: N802 - Spark listener API
        self._consumer.close()

    def onQueryProgress(self, event) -> None:  # noqa: N802 - Spark listener API
        try:
            progress = json.loads(event.progress.json)
            sources = progress.get("sources", [])
            if not sources:
                return
            end_offsets = json.loads(sources[0]["endOffset"] or "{}").get(self._topic, {})
            if not end_offsets:
                return
            partitions = [TopicPartition(self._topic, int(p)) for p in end_offsets]
            latest = self._consumer.end_offsets(partitions)
            lag = sum(
                max(latest[tp] - end_offsets[str(tp.partition)], 0) for tp in partitions
            )
            CONSUMER_LAG.set(lag)
        except Exception as e:  # noqa: BLE001 - 메트릭 수집 실패가 스트리밍 잡을 죽이면 안 됨
            print(f"[metrics] consumer lag 계산 실패(무시): {e}", flush=True)


def main() -> None:
    spark_version = __import__("pyspark").__version__
    scala_kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{spark_version}"

    spark = (
        SparkSession.builder.appName("kafka-to-timescaledb")
        .config("spark.jars.packages", scala_kafka_package)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    metrics_port = int(os.environ.get("STREAMING_METRICS_PORT", "8000"))
    start_http_server(metrics_port)

    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = os.environ.get("KAFKA_TOPIC", "readings.raw")
    spark.streams.addListener(ConsumerLagListener(bootstrap_servers, topic))

    query = build_query(spark)
    query.awaitTermination()


if __name__ == "__main__":
    main()
