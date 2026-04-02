# Clickstream Pipeline — Implementation Plan

---

## Phase 1: Project Scaffold

**Goal:** Establish repo structure and base config files before writing any real code.

- [x] 1.1 Create directory structure (`generator/`, `kafka/`, `spark/`, `postgres/`, `tests/`)
- [x] 1.2 Create `.env.example` with placeholder values (DB credentials, Kafka host, ports)
- [x] 1.3 Create root `.gitignore` (ignore `spark/checkpoints/`, `*.pkl`, `__pycache__`, `.env`)
- [x] 1.4 Create `requirements.txt` files for `generator/` and `spark/`

---

## Phase 2: Docker Compose Infrastructure

**Goal:** Get all backing services running locally with one command.

- [x] 2.1 Write `docker-compose.yml` — services: `zookeeper`, `kafka`, `kafka-ui`, `postgres`, `generator`, `spark`
- [x] 2.2 Configure Kafka broker (`kafka/config/server.properties`) — advertised listeners, log retention 24h
- [x] 2.3 Write `kafka/topics.sh` — create `clickstream_events` topic (4 partitions, replication 1)
- [x] 2.4 Write `postgres/init.sql` — create `session_features` and `dead_letter` tables
- [ ] 2.5 Smoke test: `docker-compose up zookeeper kafka postgres` — verify all three healthy

---

## Phase 3: Event Schema & Generator

**Goal:** Produce realistic synthetic click events to Kafka.

- [x] 3.1 Write `generator/schemas.py` — Pydantic `ClickEvent` (all 12 fields, UUID/timestamp/range validation)
- [x] 3.2 Write `generator/session_factory.py` — session lifecycle; lognormal time, beta scroll, bot vs human profiles
- [x] 3.3 Write `generator/generator.py` — confluent-kafka producer, `acks=all`, idempotent, snappy, keyed by `session_id`
- [x] 3.4 Write `generator/Dockerfile`
- [ ] 3.5 Run generator, open Kafka UI — confirm events appear in `clickstream_events` topic

---

## Phase 4: Generator Tests

**Goal:** Validate schema and session logic without Kafka dependency.

- [x] 4.1 Write `tests/test_generator.py` — schema rejects invalid events, accepts valid ones
- [x] 4.2 Session factory: first event is always pageview, bots have low time/scroll
- [x] 4.3 Run `pytest tests/test_generator.py -v` — 24/24 passed

---

## Phase 5: Spark — Kafka Ingestion & Deserialization

**Goal:** Read raw events from Kafka and parse JSON into typed columns.

- [x] 5.1 Write `spark/Dockerfile` (Spark 3.5 + PySpark + Kafka connector + PostgreSQL JDBC)
- [x] 5.2 Add Spark `requirements.txt` (pyspark, joblib, scikit-learn, psycopg2)
- [x] 5.3 Define Spark schema in `streaming_job.py` mirroring the event schema
- [x] 5.4 Implement `readStream` from Kafka (`startingOffsets=latest`, `failOnDataLoss=false`, `maxOffsetsPerTrigger=10000`)
- [x] 5.5 Implement `from_json` with `PERMISSIVE` mode; route `_corrupt_record` rows to `dead_letter` via `foreachBatch`

---

## Phase 6: Session Feature Extraction

**Goal:** Aggregate per-session features over 10-minute tumbling windows.

- [x] 6.1 Write `spark/jobs/features.py` — watermark 2 min, tumbling window 10 min, group by `session_id`
- [x] 6.2 7 aggregations: `event_count`, `avg_time_on_page_ms`, `avg_scroll_depth`, `max_scroll_depth`, `unique_pages`, `unique_categories`, `stddev_time_on_page`
- [x] 6.3 Write `tests/test_features.py` — static `createDataFrame()` tests, no Kafka needed
- [ ] 6.4 Run `pytest tests/test_features.py -v` — all pass

---

## Phase 7: ML Model — Offline Training

**Goal:** Train and serialize a classifier on synthetic historical data.

**Decision: bot detection** — behavioral (time, scroll, event frequency), not rule-based.

- [x] 7.1 ~~Decide prediction target~~ — **bot detection** chosen
- [x] 7.2 Write `spark/models/train_offline.py` — synthetic human/bot dataset, `RandomForestClassifier` pipeline, `joblib` serialize to `classifier.pkl`
- [x] 7.3 Run script and verify classification report — 100% accuracy on held-out split (synthetic data)

---

## Phase 8: Spark — ML Inference Integration

**Goal:** Apply the trained model to each window's features at stream time.

- [x] 8.1 Write `spark/jobs/inference.py` — load `classifier.pkl` once at startup, broadcast to executors
- [x] 8.2 `predict_udf` (StringType) — calls `bc_model.value.predict()`, handles nulls gracefully
- [x] 8.3 Apply UDF in `apply_inference()`, adds `prediction` column
- [x] 8.4 Write `tests/test_inference.py` — model loads, predicts correct labels, probabilities sensible
- [x] 8.5 Run `pytest tests/test_inference.py -v` — 11/11 passed

---

## Phase 9: PostgreSQL Sink

**Goal:** Write enriched session features to PostgreSQL via JDBC.

- [x] 9.1 Wire `writeStream` — JDBC via `foreachBatch`, `outputMode("update")`, 30s trigger, checkpoint volume
- [x] 9.2 Docker volume for checkpoints — job resumes correctly after restart
- [ ] 9.3 Start full stack: `docker-compose up` — let it run for one full 10-minute window
- [ ] 9.4 Query `session_features` in Postgres — confirm rows written, `prediction` populated
- [ ] 9.5 Manually produce bad JSON to Kafka — confirm row appears in `dead_letter`

---

## Phase 10: End-to-End Validation

**Goal:** Verify the full pipeline runs stably and hits performance targets.

- [ ] 10.1 Run all tests: `pytest tests/ -v` — full suite passes
- [ ] 10.2 Sustain load 10+ minutes; confirm throughput >= 5,000 events/sec
- [ ] 10.3 Measure end-to-end latency (event timestamp → `processed_at` in Postgres) — confirm < 60s
- [ ] 10.4 Simulate Spark restart — confirm checkpoint resumes, no event reprocessing
- [ ] 10.5 Record metrics for Medium article and presentation

---

## Phase 11: Cleanup & Delivery

**Goal:** Polish for submission.

- [ ] 11.1 Verify no debug sinks or temp prints in production code paths
- [ ] 11.2 Confirm `.env.example` complete, `.env` gitignored
- [ ] 11.3 Final PR review — no self-merges per hard rules
- [ ] 11.4 Tag release commit

---

## Build Order (Quick Reference)

```
Phase 1  →  Phase 2  →  Phase 3  →  Phase 4
                                        ↓
Phase 5  →  Phase 6  →  Phase 7  →  Phase 8
                                        ↓
                        Phase 9  →  Phase 10  →  Phase 11
```

Phases 3 and 5 can be developed in parallel once Phase 2 is complete.
Phases 4, 6, and 8 (tests) should follow immediately after their implementation phase.
