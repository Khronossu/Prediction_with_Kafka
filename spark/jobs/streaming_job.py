"""
Main Spark Structured Streaming job.

Pipeline:
  Kafka → parse JSON (PERMISSIVE) → feature extraction → ML inference → PostgreSQL
  Bad records → dead_letter table
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, lit
from pyspark.sql.types import (
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from features import extract_features
from inference import apply_inference, load_and_broadcast, make_predict_udf

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "clickstream_events")
PG_URL = "jdbc:postgresql://{host}:{port}/{db}".format(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "clickstream"),
)
PG_USER = os.getenv("POSTGRES_USER", "clickstream")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "clickstream")
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/checkpoints/session_features")
DEAD_LETTER_CHECKPOINT = "/checkpoints/dead_letter"

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": KAFKA_BOOTSTRAP,
    "subscribe": KAFKA_TOPIC,
    "startingOffsets": "latest",
    "failOnDataLoss": "false",
    "maxOffsetsPerTrigger": "10000",
}

PG_OPTIONS = {
    "url": PG_URL,
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# ---------------------------------------------------------------------------
# Event schema — mirrors generator/schemas.py ClickEvent
# ---------------------------------------------------------------------------

EVENT_SCHEMA = StructType([
    StructField("event_id",         StringType(),  True),
    StructField("session_id",       StringType(),  True),
    StructField("user_id",          StringType(),  True),
    StructField("timestamp",        StringType(),  True),
    StructField("page",             StringType(),  True),
    StructField("page_category",    StringType(),  True),
    StructField("referrer",         StringType(),  True),
    StructField("device",           StringType(),  True),
    StructField("user_agent",       StringType(),  True),
    StructField("time_on_page_ms",  IntegerType(), True),
    StructField("scroll_depth_pct", FloatType(),   True),
    StructField("event_type",       StringType(),  True),
])


# ---------------------------------------------------------------------------
# Dead letter writer
# ---------------------------------------------------------------------------

def _write_dead_letter(batch_df, batch_id):
    """Persist malformed events (PERMISSIVE _corrupt_record) to dead_letter."""
    bad = batch_df.filter(col("_corrupt_record").isNotNull()).select(
        col("_corrupt_record").alias("raw_value"),
        lit("JSON parse error").alias("error"),
        current_timestamp().alias("received_at"),
    )
    if bad.count() > 0:
        bad.write.mode("append").jdbc(
            url=PG_OPTIONS["url"],
            table="dead_letter",
            properties={k: v for k, v in PG_OPTIONS.items() if k != "url"},
        )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    spark = (
        SparkSession.builder
        .appName("clickstream-streaming")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        # Snappy codec support
        .config("spark.io.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Load model once, broadcast to executors
    bc_model = load_and_broadcast(spark)
    predict_udf = make_predict_udf(bc_model)

    # ---------------------------------------------------------------------------
    # Ingest from Kafka
    # ---------------------------------------------------------------------------
    raw = (
        spark.readStream
        .format("kafka")
        .options(**KAFKA_OPTIONS)
        .load()
    )

    # ---------------------------------------------------------------------------
    # Deserialize — PERMISSIVE keeps corrupt rows with _corrupt_record populated
    # ---------------------------------------------------------------------------
    schema_with_corrupt = EVENT_SCHEMA.add(StructField("_corrupt_record", StringType(), True))

    parsed_raw = (
        raw
        .select(from_json(col("value").cast("string"), schema_with_corrupt,
                          {"mode": "PERMISSIVE"}).alias("data"))
        .select("data.*")
    )

    # Route bad records to dead letter (foreachBatch handles non-streaming writes)
    dead_letter_query = (
        parsed_raw
        .filter(col("_corrupt_record").isNotNull())
        .writeStream
        .outputMode("append")
        .foreachBatch(_write_dead_letter)
        .option("checkpointLocation", DEAD_LETTER_CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start()
    )

    # Keep only valid, fully-parsed events
    parsed = (
        parsed_raw
        .filter(col("_corrupt_record").isNull())
        .filter(col("session_id").isNotNull())
        .withColumn("timestamp", col("timestamp").cast(TimestampType()))
        .drop("_corrupt_record")
    )

    # ---------------------------------------------------------------------------
    # Feature extraction
    # ---------------------------------------------------------------------------
    features = extract_features(parsed)

    # ---------------------------------------------------------------------------
    # ML inference
    # ---------------------------------------------------------------------------
    enriched = apply_inference(features, predict_udf)

    # ---------------------------------------------------------------------------
    # Write to PostgreSQL
    # ---------------------------------------------------------------------------
    def write_to_postgres(batch_df, batch_id):
        batch_df.write.mode("append").jdbc(
            url=PG_OPTIONS["url"],
            table="session_features",
            properties={k: v for k, v in PG_OPTIONS.items() if k != "url"},
        )

    features_query = (
        enriched
        .writeStream
        .outputMode("update")
        .foreachBatch(write_to_postgres)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
