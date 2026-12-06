#!/usr/bin/env bash
# Регистрация File Sink коннекторов в Kafka Connect (PUT идемпотентен)
set -e
CONNECT=http://kafka-connect:8083

until curl -sf $CONNECT/connectors >/dev/null; do echo "waiting for kafka-connect..."; sleep 5; done

for f in /connectors/*.json; do
  name=$(basename "$f" .json)
  echo "register $name"
  curl -sf -X PUT -H "Content-Type: application/json" --data @"$f" $CONNECT/connectors/$name/config
  echo
done

sleep 10
for f in /connectors/*.json; do
  curl -s $CONNECT/connectors/$(basename "$f" .json)/status; echo
done
