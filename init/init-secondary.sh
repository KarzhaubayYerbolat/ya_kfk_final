#!/usr/bin/env bash
# Топики второго (аналитического) кластера. Топики primary.* создаёт MirrorMaker 2.
set -e
BS=kafka-b1:29092,kafka-b2:29092,kafka-b3:29092

until kafka-topics --bootstrap-server $BS --list >/dev/null 2>&1; do
  echo "waiting for secondary kafka..."; sleep 5
done

# Рекомендации: compact — храним последнюю рекомендацию по каждому пользователю
kafka-topics --bootstrap-server $BS --create --if-not-exists --topic recommendations \
  --partitions 3 --replication-factor 3 --config min.insync.replicas=2 --config cleanup.policy=compact

kafka-topics --bootstrap-server $BS --describe --topic recommendations
echo "secondary cluster initialized"
