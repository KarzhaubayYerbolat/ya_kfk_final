#!/usr/bin/env bash
# Создание топиков и ACL в основном кластере (выполняется от super user "admin" по TLS)
set -e
BS=kafka-a1:19092,kafka-a2:19092,kafka-a3:19092
CFG=/etc/kafka/client/admin.properties

until kafka-topics --bootstrap-server $BS --command-config $CFG --list >/dev/null 2>&1; do
  echo "waiting for primary kafka..."; sleep 5
done

topic() {
  kafka-topics --bootstrap-server $BS --command-config $CFG --create --if-not-exists \
    --topic "$1" --partitions 3 --replication-factor 3 --config min.insync.replicas=2 "${@:2}"
}

topic shop-products                                   # SHOP API -> сырые товары
topic banned-products --config cleanup.policy=compact # список запрещённых товаров (key = product_id)
topic products-filtered                               # товары после фильтрации (Faust)
topic client-queries                                  # запросы клиентов (CLIENT API)

acl() { kafka-acls --bootstrap-server $BS --command-config $CFG --add --force "$@"; }

# SHOP API: только запись в shop-products (больше никто писать туда не может)
acl --allow-principal User:shop-api --operation Write --operation Describe --topic shop-products

# CLIENT API: только запись запросов
acl --allow-principal User:client-api --operation Write --operation Describe --topic client-queries

# Модератор (CLI управления списком запрещённых товаров)
acl --allow-principal User:moderator --operation Write --operation Read --operation Describe --topic banned-products
acl --allow-principal User:moderator --operation Read --group moderator --resource-pattern-type prefixed

# Faust (app id = product-filter)
acl --allow-principal User:stream-processor --operation Read --operation Describe --topic shop-products
acl --allow-principal User:stream-processor --operation Read --operation Describe --topic banned-products
acl --allow-principal User:stream-processor --operation Write --operation Describe --topic products-filtered
acl --allow-principal User:stream-processor --operation All --topic product-filter --resource-pattern-type prefixed
acl --allow-principal User:stream-processor --operation All --group product-filter --resource-pattern-type prefixed
acl --allow-principal User:stream-processor --operation Describe --cluster

# Kafka Connect (File Sink): читает только отфильтрованные данные и запросы клиентов
acl --allow-principal User:connect --operation Read --operation Describe --topic products-filtered
acl --allow-principal User:connect --operation Read --operation Describe --topic client-queries
acl --allow-principal User:connect --operation All --topic connect- --resource-pattern-type prefixed
acl --allow-principal User:connect --operation All --group connect- --resource-pattern-type prefixed

# MirrorMaker 2: чтение реплицируемых топиков
for t in products-filtered client-queries; do
  acl --allow-principal User:mirror-maker --operation Read --operation Describe --operation DescribeConfigs --topic $t
done
acl --allow-principal User:mirror-maker --operation Read --operation Describe --group '*'
acl --allow-principal User:mirror-maker --operation Describe --cluster

kafka-topics --bootstrap-server $BS --command-config $CFG --describe
kafka-acls --bootstrap-server $BS --command-config $CFG --list
echo "primary cluster initialized"
