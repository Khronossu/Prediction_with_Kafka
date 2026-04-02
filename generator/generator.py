"""
Synthetic clickstream event producer.

Maintains a pool of active sessions and continuously produces events
to the clickstream_events Kafka topic, keyed by session_id.
"""

from __future__ import annotations

import os
import random
import signal
import sys
import time
import uuid

from confluent_kafka import Producer
from dotenv import load_dotenv

from session_factory import SessionFactory

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "clickstream_events")
EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "500"))
NUM_SESSIONS = int(os.getenv("NUM_SESSIONS", "50"))
BOT_RATIO = float(os.getenv("BOT_RATIO", "0.1"))  # 10% of sessions are bots

producer_config = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "snappy",
    "linger.ms": 5,
    "batch.size": 16384,
}

_running = True


def _shutdown(signum, frame):
    global _running
    print("\n[generator] Shutting down...", flush=True)
    _running = False


def _delivery_report(err, msg):
    if err:
        print(f"[generator] Delivery failed: {err}", flush=True)


def _new_session() -> SessionFactory:
    is_bot = random.random() < BOT_RATIO
    return SessionFactory(session_id=str(uuid.uuid4()), is_bot=is_bot)


def run():
    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    producer = Producer(producer_config)
    print(f"[generator] Connected to {BOOTSTRAP_SERVERS}, topic={TOPIC}", flush=True)
    print(f"[generator] Target: {EVENTS_PER_SECOND} events/sec across {NUM_SESSIONS} sessions", flush=True)

    # Initialise session pool
    sessions: list[SessionFactory] = [_new_session() for _ in range(NUM_SESSIONS)]

    interval = 1.0 / EVENTS_PER_SECOND
    events_sent = 0
    start = time.monotonic()

    while _running:
        loop_start = time.monotonic()

        # Pick a random active session and emit one event
        session = random.choice(sessions)
        events = list(session.generate_events(1))
        if not events:
            # Session exhausted — replace it
            sessions[sessions.index(session)] = _new_session()
            continue

        event = events[0]
        payload = event.to_json().encode("utf-8")
        key = event.session_id.encode("utf-8")

        producer.produce(
            topic=TOPIC,
            key=key,
            value=payload,
            on_delivery=_delivery_report,
        )

        events_sent += 1

        # Periodically replace sessions to simulate churn (~5% chance per event)
        if random.random() < 0.05:
            idx = random.randint(0, NUM_SESSIONS - 1)
            sessions[idx] = _new_session()

        # Rate limiting
        elapsed = time.monotonic() - loop_start
        sleep_for = interval - elapsed
        if sleep_for > 0:
            time.sleep(sleep_for)

        # Poll for delivery callbacks + print stats every 10k events
        producer.poll(0)
        if events_sent % 10_000 == 0:
            total_elapsed = time.monotonic() - start
            rate = events_sent / total_elapsed
            print(f"[generator] {events_sent:,} events sent ({rate:.0f} ev/s)", flush=True)

    producer.flush()
    print(f"[generator] Done. Total events sent: {events_sent:,}", flush=True)


if __name__ == "__main__":
    run()
