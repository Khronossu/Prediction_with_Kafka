# Clickstream Real-time Pipeline

Real-time clickstream processing pipeline built for a Big Data course.
Synthetic user session events are produced to Kafka, processed by Spark Structured Streaming,
classified for bot detection, and written to PostgreSQL.

---

## Architecture

```
Synthetic Click Generator (Python)
        │  JSON events, keyed by session_id
        ▼
Kafka  ─  topic: clickstream_events (4 partitions)
        │  Spark Kafka connector
        ▼
Spark Structured Streaming
  ├── Parse JSON (PERMISSIVE — bad records → dead_letter)
  ├── 10-min tumbling window aggregations per session
  └── Bot detection inference (broadcast RandomForest model)
        │
        ▼
PostgreSQL
  ├── session_features  (aggregated features + prediction)
  └── dead_letter       (malformed events)
```

---

## Stack

| Layer | Tool | Version |
|---|---|---|
| Event streaming | Apache Kafka | 3.7 |
| Stream processing | Spark Structured Streaming | 3.5 |
| Orchestration | Docker Compose | — |
| Sink | PostgreSQL | 15 |
| Language | Python | 3.11 |
| ML | scikit-learn | 1.4 |
| Testing | pytest | — |

---

## Project Structure

```
├── generator/
│   ├── schemas.py            # Pydantic ClickEvent schema
│   ├── session_factory.py    # Session lifecycle + bot/human profiles
│   ├── generator.py          # Kafka producer (acks=all, idempotent, snappy)
│   └── Dockerfile
├── spark/
│   ├── jobs/
│   │   ├── streaming_job.py  # Main Spark Structured Streaming job
│   │   ├── features.py       # Windowed session feature extraction
│   │   └── inference.py      # Broadcast model + predict UDF
│   ├── models/
│   │   └── train_offline.py  # Offline model training script
│   └── Dockerfile
├── kafka/
│   ├── topics.sh             # Topic creation script
│   └── config/
│       └── server.properties
├── postgres/
│   └── init.sql              # Schema: session_features, dead_letter
├── tests/
│   ├── test_generator.py     # Schema validation + session lifecycle (24 tests)
│   ├── test_features.py      # Feature extraction on static DataFrames (8 tests)
│   └── test_inference.py     # Model load + label prediction (11 tests)
├── docker-compose.yml
└── .env.example
```

---

## Quick Start

### 1. Prerequisites

- Docker + Docker Compose
- Python 3.11

### 2. Configure environment

```bash
cp .env.example .env
```

### 3. Start infrastructure

```bash
docker-compose up zookeeper kafka postgres
```

### 4. Create Kafka topic

```bash
docker exec kafka bash /topics.sh
```

### 5. Train the model

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r spark/requirements.txt
python spark/models/train_offline.py
```

### 6. Start the full stack

```bash
docker-compose up
```

Kafka UI available at [http://localhost:8080](http://localhost:8080)

---

## Event Schema

```json
{
  "event_id":        "uuid4",
  "session_id":      "uuid4",
  "user_id":         "uuid4 | null",
  "timestamp":       "ISO8601",
  "page":            "/category/electronics/laptop",
  "page_category":   "electronics",
  "referrer":        "/home",
  "device":          "mobile | desktop | tablet",
  "user_agent":      "string",
  "time_on_page_ms": 3200,
  "scroll_depth_pct": 0.72,
  "event_type":      "pageview | click | add_to_cart | search"
}
```

`session_id` is the Kafka message key — all events in a session land on the same partition.

---

## ML — Bot Detection

Model: `RandomForestClassifier` (scikit-learn, wrapped in a `StandardScaler` pipeline)

Trained offline on synthetic data. Features used per 10-minute window:

| Feature | Description |
|---|---|
| `event_count` | Total events in window |
| `avg_time_on_page_ms` | Average time spent per page |
| `avg_scroll_depth` | Average scroll percentage |
| `max_scroll_depth` | Maximum scroll in window |
| `stddev_time_on_page` | Consistency of time (bots are uniform) |
| `unique_pages` | Number of distinct pages visited |
| `unique_categories` | Number of distinct categories visited |

Bots: high event count, very short time on page, near-zero scroll, low page variety.

---

## Running Tests

```bash
# Generator + schema tests (no external deps)
pytest tests/test_generator.py -v

# Feature extraction tests (requires pyspark)
pytest tests/test_features.py -v

# Inference tests (requires trained model)
pytest tests/test_inference.py -v

# All
pytest tests/ -v
```

---

## Performance Targets

| Metric | Target |
|---|---|
| Throughput | 5,000 events/sec sustained |
| End-to-end latency | < 60 seconds |
| Spark trigger interval | 30 seconds |
| Watermark tolerance | 2 minutes |

---

## Branching Strategy

- `main` — stable releases only
- `develop` — integration branch, all features merge here
- `feature/*` — short-lived feature branches, deleted after merge
