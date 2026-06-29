"""Kafka readings.raw -> TimescaleDB readings 하이퍼테이블 (S3).

오프셋 커밋 시점 설계 (ADR-0006): Spark Structured Streaming은 Kafka 컨슈머 그룹 커밋이 아니라
체크포인트 디렉터리에 처리한 오프셋 구간을 기록한다. 이 커밋은 foreachBatch 콜백이 *성공적으로
반환된 뒤*(= TimescaleDB 쓰기가 끝난 뒤) 일어난다. 그래서 쓰기 중간에 프로세스가 죽으면 체크포인트가
갱신되지 않은 채로 남고, 재시작 시 Spark는 같은 오프셋 구간을 다시 읽어 같은 배치를 재처리한다 —
멱등 업서트(ON CONFLICT)라 중복 없이 안전하게 끝난다. 이게 유실 0 + 멱등을 동시에 만족시키는 핵심이다.
"""

import os
import time

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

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


def write_partition(rows) -> None:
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


def make_foreach_batch():
    def foreach_batch(batch_df, batch_id):  # noqa: ARG001 - batch_id required by Spark API
        batch_df.foreachPartition(write_partition)

    return foreach_batch


def build_query(spark: SparkSession):
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic = os.environ.get("KAFKA_TOPIC", "readings.raw")
    checkpoint_location = os.environ.get(
        "CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/kafka_to_timescaledb"
    )
    trigger_seconds = int(os.environ.get("TRIGGER_INTERVAL_SECONDS", "2"))

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = raw.select(
        from_json(col("value").cast("string"), READING_SCHEMA).alias("reading")
    ).select("reading.*")

    return (
        parsed.writeStream.foreachBatch(make_foreach_batch())
        .option("checkpointLocation", checkpoint_location)
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )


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

    query = build_query(spark)
    query.awaitTermination()


if __name__ == "__main__":
    main()
