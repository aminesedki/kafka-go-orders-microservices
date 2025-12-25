#!/usr/bin/env bash
set -euo pipefail

echo "Creating Kafka topics..."

kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic order-details --partitions 1 --replication-factor 1

kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic order-processed --partitions 1 --replication-factor 1

echo "Topics now:"
kafka-topics --bootstrap-server kafka:29092 --list
echo "Kafka topics created."