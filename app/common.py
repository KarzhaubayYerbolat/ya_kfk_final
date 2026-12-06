"""Общие настройки и утилиты для всех Python-сервисов платформы."""
import logging
import os
import ssl
import uuid

from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING

# Основной кластер (TLS + ACL)
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-a1:19092,kafka-a2:19092,kafka-a3:19092")
SSL_CA = os.getenv("KAFKA_SSL_CA", "/certs/ca.crt")
SSL_CERT = os.getenv("KAFKA_SSL_CERT")
SSL_KEY = os.getenv("KAFKA_SSL_KEY")

# Второй (аналитический) кластер
SECONDARY_BOOTSTRAP_SERVERS = os.getenv("SECONDARY_BOOTSTRAP_SERVERS", "kafka-b1:29092,kafka-b2:29092,kafka-b3:29092")

# Топики
SHOP_PRODUCTS_TOPIC = os.getenv("SHOP_PRODUCTS_TOPIC", "shop-products")
BANNED_PRODUCTS_TOPIC = os.getenv("BANNED_PRODUCTS_TOPIC", "banned-products")
FILTERED_PRODUCTS_TOPIC = os.getenv("FILTERED_PRODUCTS_TOPIC", "products-filtered")
CLIENT_QUERIES_TOPIC = os.getenv("CLIENT_QUERIES_TOPIC", "client-queries")
RECOMMENDATIONS_TOPIC = os.getenv("RECOMMENDATIONS_TOPIC", "recommendations")
# Имена топиков во втором кластере (префикс добавляет MirrorMaker 2)
MIRRORED_PRODUCTS_TOPIC = os.getenv("MIRRORED_PRODUCTS_TOPIC", "primary.products-filtered")
MIRRORED_QUERIES_TOPIC = os.getenv("MIRRORED_QUERIES_TOPIC", "primary.client-queries")

# Файловое хранилище, куда пишет Kafka Connect
STORAGE_DIR = os.getenv("STORAGE_DIR", "/storage")


def setup_logging():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


def ssl_config():
    """Настройки mTLS для confluent-kafka (librdkafka)."""
    return {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SSL",
        "ssl.ca.location": SSL_CA,
        "ssl.certificate.location": SSL_CERT,
        "ssl.key.location": SSL_KEY,
    }


def ssl_context():
    """SSLContext для faust/aiokafka."""
    context = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile=SSL_CA)
    context.load_cert_chain(SSL_CERT, keyfile=SSL_KEY)
    return context


def producer_config(base=None):
    config = dict(base if base is not None else ssl_config())
    config.update({
        "acks": "all",
        "enable.idempotence": True,
        "retries": 10,
        # murmur2 — тот же партиционер, что у Java-клиентов и Faust
        "partitioner": "murmur2_random",
    })
    return config


def delivery_report(logger):
    def callback(err, msg):
        if err is not None:
            logger.error("Delivery failed: %s", err)
        else:
            logger.info(
                "Delivered: topic=%s, partition=%d, offset=%d, key=%s",
                msg.topic(), msg.partition(), msg.offset(),
                msg.key().decode() if msg.key() else None,
            )
    return callback


def read_topic_to_end(base_config, topic, timeout=10.0):
    """Читает топик с начала до конца (high watermark) и возвращает список сообщений.

    Используется для compacted-топиков (список запрещённых товаров, рекомендации):
    consumer работает без коммитов, через assign().
    """
    consumer = Consumer({
        **base_config,
        "group.id": f"{os.getenv('READER_GROUP_PREFIX', 'reader')}-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        metadata = consumer.list_topics(topic, timeout=timeout)
        partitions = metadata.topics[topic].partitions.keys()
        ends = {}
        assignment = []
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout)
            if high > low:
                ends[p] = high
                assignment.append(TopicPartition(topic, p, OFFSET_BEGINNING))
        if not assignment:
            return []

        consumer.assign(assignment)
        messages = []
        while ends:
            msg = consumer.poll(timeout)
            if msg is None:
                break
            if msg.error():
                logging.getLogger(__name__).warning("Consumer error: %s", msg.error())
                continue
            messages.append(msg)
            if msg.offset() + 1 >= ends.get(msg.partition(), 0):
                ends.pop(msg.partition(), None)
        return messages
    finally:
        consumer.close()
