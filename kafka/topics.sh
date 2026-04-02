#!/bin/bash
# Creates all required Kafka topics.
# Run after the broker is healthy:
#   docker exec kafka bash /topics.sh

set -e

BOOTSTRAP=kafka:29092

echo "Waiting for Kafka to be ready..."
kafka-topics --bootstrap-server $BOOTSTRAP --list > /dev/null 2>&1
until [ $? -eq 0 ]; do
  sleep 2
  kafka-topics --bootstrap-server $BOOTSTRAP --list > /dev/null 2>&1
done

echo "Creating topic: clickstream_events"
kafka-topics --bootstrap-server $BOOTSTRAP \
  --create \
  --if-not-exists \
  --topic clickstream_events \
  --partitions 4 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --config compression.type=snappy

echo "Topic list:"
kafka-topics --bootstrap-server $BOOTSTRAP --list
