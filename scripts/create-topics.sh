#!/usr/bin/env bash
set -euo pipefail

RAW=${TOPIC_RAW:-weather_stream}
TRANS=${TOPIC_TRANSFORMED:-weather_transformed}

kafka-topics --create \
  --topic "$RAW" \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1 || true

kafka-topics --create \
  --topic "$TRANS" \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1 || true

kafka-topics --list --bootstrap-server kafka:9092
