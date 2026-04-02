# Clickstream Real-time Pipeline — CLAUDE.md

## Project Overview

Real-time clickstream processing pipeline built for a Big Data course.
Ingests synthetic user session events via Kafka, processes them with Spark
Structured Streaming, extracts session-level features, runs a lightweight
classifier, and writes results to PostgreSQL.

**Prediction target:** TBD — bot detection (behavioral, not rule-based) or
real-time session category interest classification. Decide before Phase 4.

---

## Architecture

```
Synthetic Click Generator (Python)
        │
        │  JSON events, keyed by session_id
        ▼
Kafka Cluster (Docker)
  topic: clickstream_events
  partitions: 4, replication: 1 (local), key: session_id
        │
        │  Spark Kafka connector
        ▼
Spark Structured Streaming
  - Parse + deserialize JSON
  - Session feature extraction (window aggregations)
  - ML inference (pre-trained model, broadcast variable)
        │
        ▼
PostgreSQL
  - session_features table (Spark writes here)
  - dead_letter table (malformed events)
```

---

## Stack

| Layer | Tool | Version |
|---|---|---|
| Event streaming | Apache Kafka | 3.7 |
| Stream processing | Apache Spark Structured Streaming | 3.5 |
| Orchestration | Docker Compose | - |
| Sink | PostgreSQL | 15 |
| Language | Python | 3.11 |
| ML | scikit-learn (offline train, online infer) | 1.4 |
| Testing | pytest | - |

---

## Project Structure

```
clickstream-pipeline/
├── CLAUDE.md
├── docker-compose.yml
├── .env.example
│
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── generator.py          # Synthetic click event producer
│   ├── session_factory.py    # Session lifecycle simulation
│   └── schemas.py            # Pydantic event schema
│
├── kafka/
│   ├── topics.sh             # Topic creation script
│   └── config/
│       └── server.properties # Broker config overrides
│
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── jobs/
│   │   ├── streaming_job.py  # Main Spark Structured Streaming job
│   │   ├── features.py       # Feature extraction logic
│   │   └── inference.py      # Model loading + broadcast inference
│   ├── models/
│   │   └── train_offline.py  # Offline model training script
│   └── checkpoints/          # Spark checkpoint directory (gitignored)
│
├── postgres/
│   └── init.sql              # Schema definitions
│
└── tests/
    ├── test_generator.py
    ├── test_features.py
    └── test_inference.py
```

---

## Event Schema

Every click event produced to Kafka has the following structure:

```json
{
  "event_id": "uuid4",
  "session_id": "uuid4",
  "user_id": "uuid4 or null (anonymous)",
  "timestamp": "ISO8601",
  "page": "/category/electronics/laptop",
  "page_category": "electronics",
  "referrer": "/home",
  "device": "mobile | desktop | tablet",
  "user_agent": "string",
  "time_on_page_ms": 3200,
  "scroll_depth_pct": 0.72,
  "event_type": "pageview | click | add_to_cart | search"
}
```

**Key design decisions:**
- `session_id` is the Kafka message key — all events in a session land on the
  same partition, ordering guaranteed per session
- `user_id` nullable — anonymous sessions are realistic and common
- `time_on_page_ms` and `scroll_depth_pct` drawn from realistic distributions
  (lognormal for time, beta for scroll)

---

## Kafka Configuration

### Topic
```
name:        clickstream_events
partitions:  4
replication: 1 (local dev), 3 (production)
retention:   24h
```

### Producer Config
```python
producer_config = {
    "bootstrap.servers": "kafka:9092",
    "acks": "all",                  # wait for all in-sync replicas
    "enable.idempotence": True,     # exactly-once producer semantics
    "compression.type": "snappy",   # reduce network + disk overhead
    "linger.ms": 5,                 # batch small events before send
    "batch.size": 16384,
}
```

**Why `acks=all`:** clickstream events are lost forever if the broker crashes
before replication. Slightly higher latency is acceptable.

### Consumer Config (Spark reads this internally)
```python
kafka_options = {
    "kafka.bootstrap.servers": "kafka:9092",
    "subscribe": "clickstream_events",
    "startingOffsets": "latest",        # on fresh start, read from now
    "failOnDataLoss": "false",          # tolerate gaps during dev restarts
    "maxOffsetsPerTrigger": "10000",    # backpressure control
}
```

---

## Spark Structured Streaming Job

### Core Pattern

```python
# NOT this (batch — static DataFrame, reads a fixed dataset)
df = spark.read.parquet("path/...")

# THIS (streaming — unbounded DataFrame, same API, different execution)
df = spark.readStream.format("kafka").options(**kafka_options).load()
```

### Deserialization

```python
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType

schema = StructType([...])  # mirrors event schema above

parsed = (
    df
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("timestamp", col("timestamp").cast("timestamp"))
)
```

### Session Feature Extraction

Window: **10-minute tumbling window** on `timestamp`, grouped by `session_id`.

```python
from pyspark.sql.functions import window, count, avg, max, stddev, countDistinct

features = (
    parsed
    .withWatermark("timestamp", "2 minutes")   # tolerate 2-min late arrivals
    .groupBy(
        window(col("timestamp"), "10 minutes"),
        col("session_id")
    )
    .agg(
        count("*").alias("event_count"),
        avg("time_on_page_ms").alias("avg_time_on_page_ms"),
        avg("scroll_depth_pct").alias("avg_scroll_depth"),
        max("scroll_depth_pct").alias("max_scroll_depth"),
        countDistinct("page").alias("unique_pages"),
        countDistinct("page_category").alias("unique_categories"),
        stddev("time_on_page_ms").alias("stddev_time_on_page"),
    )
)
```

**Why `withWatermark("timestamp", "2 minutes")`:**
Late events beyond 2 minutes are dropped. Without a watermark Spark holds
state forever — memory leak in production.

**Why tumbling window not session window:**
`session_window()` in PySpark is less stable and harder to reason about for
a course project. 10-minute tumbling is a reasonable approximation. Note this
in the Medium article as a production tradeoff.

### Output Mode

```python
query = (
    features
    .writeStream
    .outputMode("update")       # only emit updated rows each trigger
    .format("jdbc")
    .option("url", "jdbc:postgresql://postgres:5432/clickstream")
    .option("dbtable", "session_features")
    .option("checkpointLocation", "/checkpoints/session_features")
    .trigger(processingTime="30 seconds")
    .start()
)
```

**Why `update` mode:** `append` only works for finalized aggregations.
`complete` re-writes the entire result table every trigger — expensive.
`update` emits only changed rows.

---

## ML Inference

Model is **trained offline** on synthetic historical data, serialized with
joblib, loaded into the Spark driver once at startup, and broadcast to all
executors.

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
import joblib

model = joblib.load("/models/classifier.pkl")
bc_model = spark.sparkContext.broadcast(model)

@udf(StringType())
def predict_udf(event_count, avg_time, avg_scroll, stddev_time, unique_pages):
    features = [[event_count, avg_time, avg_scroll, stddev_time, unique_pages]]
    return str(bc_model.value.predict(features)[0])
```

**Why broadcast:** Spark executors are separate processes. Without
broadcasting, each executor would reload the model from disk on every
micro-batch — slow and wasteful.

**Model:** scikit-learn `LogisticRegression` or `RandomForestClassifier`.
Kept simple intentionally — the pipeline is the point, not the model.

---

## PostgreSQL Schema

```sql
-- Session-level features + prediction (Spark writes here)
CREATE TABLE session_features (
    session_id          UUID,
    window_start        TIMESTAMPTZ,
    window_end          TIMESTAMPTZ,
    event_count         INT,
    avg_time_on_page_ms FLOAT,
    avg_scroll_depth    FLOAT,
    max_scroll_depth    FLOAT,
    unique_pages        INT,
    unique_categories   INT,
    stddev_time         FLOAT,
    prediction          TEXT,
    processed_at        TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (session_id, window_start)
);

-- Malformed events that failed JSON parsing
CREATE TABLE dead_letter (
    raw_value   TEXT,
    error       TEXT,
    received_at TIMESTAMPTZ DEFAULT NOW()
);
```

---

## Docker Compose Services

```
zookeeper     — Kafka dependency
kafka         — Single broker (local dev)
kafka-ui      — Kafka UI for topic inspection during dev
generator     — Python click event producer
spark         — Spark Structured Streaming job
postgres      — Sink database
```

---

## Performance Targets

| Metric | Target |
|---|---|
| Throughput | 5,000 events/sec sustained |
| End-to-end latency | < 60 seconds (generator → PostgreSQL) |
| Spark trigger interval | 30 seconds |
| Watermark tolerance | 2 minutes |

Measure and report these in the Medium article and presentation.

---

## Testing

```
tests/test_generator.py     — event schema validation, session lifecycle
tests/test_features.py      — feature extraction on static DataFrames
tests/test_inference.py     — model loads, predict returns expected labels
```

Run with: `pytest tests/ -v`

Feature extraction tests use `spark.createDataFrame()` on static data —
no Kafka dependency needed for unit tests.

---

## Build Order

1. `docker-compose up zookeeper kafka postgres`
2. Run `kafka/topics.sh` to create topic
3. `docker-compose up generator` — verify events arrive in Kafka UI
4. Train offline model: `python spark/models/train_offline.py`
5. `docker-compose up spark` — verify `session_features` writing to Postgres
6. Run throughput test, record latency metrics

---

## Hard Rules

- Spark job must not crash on malformed events — use `PERMISSIVE` parse mode,
  route bad records to `dead_letter` table
- Watermark must be set before any stateful aggregation — no exceptions
- Model loaded once at job startup, broadcast to executors — never load

  inside a UDF
- Checkpoint directory persisted via Docker volume — job must resume
  correctly after restart without reprocessing all events
- No self-merging on GitHub — all changes via PR

---

## Open Decisions

- [x] Final prediction target: **bot detection** — behavioral (time_on_page_ms, scroll_depth_pct, event frequency), not rule-based