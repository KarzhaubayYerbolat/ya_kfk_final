# Аналитическая платформа маркетплейса «Покупай выгодно»

## Запуск

```bash
docker compose up -d --build
```

Сертификаты уже лежат в `certs/` (перегенерация: `bash scripts/gen-certs.sh`).
Порядок старта задан через `depends_on`, первые рекомендации появляются через 2–3 минуты.

UI: Kafka UI http://localhost:8080 · HDFS http://localhost:9870 · Prometheus http://localhost:9090 ·
Alertmanager http://localhost:19093 · Grafana http://localhost:3000 (admin/admin)

## Архитектура

```
SHOP API ──► shop-products ──► Faust (фильтр по banned-products) ──► products-filtered
CLIENT API ──► client-queries                                              │
                    │                                                      │
                    └──────────────┬───────────────────────────────────────┘
       Kafka PRIMARY (TLS + ACL)   ├──► Kafka Connect ──► storage/*.jsonl
                                   └──► MirrorMaker 2
                                             ▼
       Kafka SECONDARY ──► hdfs-consumer ──► HDFS ──► Spark ──► recommendations

Prometheus (JMX Exporter) ──► Grafana, Alertmanager ──► alert-receiver
```

## Технологии

Kafka (Confluent 7.4.4) + ZooKeeper, TLS + ACL, MirrorMaker 2, Python (confluent-kafka), Faust,
Kafka Connect (FileStreamSink), HDFS 3.3.6, Spark 3.5.1, JMX Exporter, Prometheus, Grafana, Alertmanager.

## Шаг 1. Источники данных

- **SHOP API** — `app/shop_api.py`: читает `data/products.json` и отправляет товары в топик `shop-products`.
- **CLIENT API** — `app/client_api.py`: команды поиска товара по имени и получения рекомендаций.
  Каждый запрос отправляется в топик `client-queries`, а оттуда через Kafka Connect попадает в хранилище.

```bash
docker compose run --rm client-api --user user_1 search "умные часы"
docker compose run --rm client-api --user user_1 recommend
```

## Шаг 2. Kafka, топики, TLS, ACL, отказоустойчивость

- Основной кластер: 3 брокера (`kafka/primary/*.properties`). Все листенеры работают по SSL с `ssl.client.auth=required`.
- Топики (`init/init-primary.sh`): `shop-products`, `banned-products` (compact), `products-filtered`, `client-queries`.
  У всех топиков 3 партиции, `replication-factor=3`, `min.insync.replicas=2`.
- ACL: `allow.everyone.if.no.acl.found=false`, principal определяется по CN сертификата. Права у каждого сервиса минимальные.
  Например, в `shop-products` может писать только `shop-api`.
- Дублирование: MirrorMaker 2 (`mirror-maker/mm2.properties`) копирует `products-filtered` и `client-queries`
  во второй кластер (3 брокера) под именами `primary.*`.

```bash
docker logs init-primary      # describe топиков и список ACL
# запись чужим сертификатом -> TopicAuthorizationException
docker exec -it kafka-a1 kafka-console-producer --bootstrap-server kafka-a1:19092 \
  --producer.config /etc/kafka/client/client-api.properties --topic shop-products
```

## Шаг 3. Аналитическая система (базовый вариант)

1. `app/hdfs_consumer.py` читает второй кластер и пишет данные в HDFS (`/data/products`, `/data/client-queries`).
2. `spark/analytics_job.py` раз в минуту считает аналитику. Для каждого пользователя определяется любимая категория
   по его поискам, затем выбираются топ-3 товара этой категории.
3. Рекомендации записываются в топик `recommendations` второго кластера.

```bash
docker exec namenode hdfs dfs -ls -R /data
docker exec kafka-b1 kafka-console-consumer --bootstrap-server kafka-b1:29092 \
  --topic recommendations --from-beginning --property print.key=true --timeout-ms 10000
```

## Шаг 4. Потоковая обработка (Faust)

- Список запрещённых товаров хранится в топике `banned-products`, начальное содержимое — `data/banned_products.json`.
  Управлять списком можно через CLI `app/banned_cli.py`.
- `app/stream_processor.py` читает `shop-products` и проверяет каждый товар по таблице запрещённых.
  Разрешённые товары отправляются в `products-filtered`.

```bash
docker compose run --rm banned-cli list
docker compose run --rm banned-cli add 12350 --reason "тест"
docker compose run --rm banned-cli remove 12350
docker logs stream-processor | grep "filtered out"     # 12348 и 12352 отфильтрованы
```

## Шаг 5. Хранение данных (базовый вариант)

Kafka Connect `FileStreamSinkConnector` (`connect/*.json`) пишет в файлы только отфильтрованные данные:
`products-filtered` → `storage/products.jsonl`, `client-queries` → `storage/client-queries.jsonl`.

```bash
curl http://localhost:8083/connectors/products-file-sink/status
cat storage/products.jsonl
```

## Шаг 6. Мониторинг

- JMX Exporter подключён к каждому брокеру (`kafka/Dockerfile`, `kafka/jmx-exporter.yml`), метрики собирает Prometheus.
- Дашборд Grafana **Kafka Cluster** показывает: брокеры online, контроллер, under-replicated и offline партиции,
  сообщения в секунду, байты in/out, JVM heap.
- Alertmanager при падении брокера (`KafkaBrokerDown`) отправляет оповещение на webhook `alert-receiver`.
  Для Telegram нужно раскомментировать блок в `monitoring/alertmanager/alertmanager.yml`.

```bash
docker stop kafka-a3
docker logs -f alert-receiver   # ALERT [FIRING] KafkaBrokerDown ...
docker start kafka-a3
```
