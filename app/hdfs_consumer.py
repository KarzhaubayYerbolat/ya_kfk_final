"""Consumer второго кластера: перекладывает данные из Kafka в Data Lake (HDFS).

Читает зеркальные топики (MirrorMaker 2) пачками и пишет их JSON Lines-файлами
в HDFS через WebHDFS. Offset коммитится только после успешной записи в HDFS
(at-least-once).
"""
import logging
import os
import time
import uuid

import requests
from confluent_kafka import Consumer

from common import MIRRORED_PRODUCTS_TOPIC, MIRRORED_QUERIES_TOPIC, SECONDARY_BOOTSTRAP_SERVERS, setup_logging

setup_logging()
logger = logging.getLogger("hdfs-consumer")

WEBHDFS_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
HDFS_USER = os.getenv("HDFS_USER", "root")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
FLUSH_INTERVAL = float(os.getenv("FLUSH_INTERVAL", "10"))

TOPIC_TO_DIR = {
    MIRRORED_PRODUCTS_TOPIC: "/data/products",
    MIRRORED_QUERIES_TOPIC: "/data/client-queries",
}


def hdfs_request(method, path, **params):
    params["user.name"] = HDFS_USER
    return requests.request(method, f"{WEBHDFS_URL}{path}", params=params, allow_redirects=False, timeout=30)


def wait_for_hdfs():
    while True:
        try:
            for directory in TOPIC_TO_DIR.values():
                hdfs_request("PUT", directory, op="MKDIRS").raise_for_status()
            logger.info("HDFS is ready")
            return
        except Exception as exc:
            logger.info("Waiting for HDFS: %s", exc)
            time.sleep(5)


def write_file(directory, lines):
    path = f"{directory}/part-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}.jsonl"
    # WebHDFS: namenode отвечает 307 с адресом datanode, куда отправляются данные
    response = hdfs_request("PUT", path, op="CREATE", overwrite="false")
    if response.status_code != 307:
        response.raise_for_status()
    data = ("\n".join(lines) + "\n").encode("utf-8")
    requests.put(response.headers["Location"], data=data, timeout=30).raise_for_status()
    logger.info("Written %d records to hdfs://%s", len(lines), path)


def flush(consumer, buffers):
    for topic, lines in buffers.items():
        if lines:
            write_file(TOPIC_TO_DIR[topic], lines)
    consumer.commit(asynchronous=False)
    for lines in buffers.values():
        lines.clear()


def main():
    wait_for_hdfs()
    consumer = Consumer({
        "bootstrap.servers": SECONDARY_BOOTSTRAP_SERVERS,
        "group.id": "hdfs-consumer",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "topic.metadata.refresh.interval.ms": 5000,
    })
    consumer.subscribe(list(TOPIC_TO_DIR))
    logger.info("Subscribed to %s", list(TOPIC_TO_DIR))

    buffers = {topic: [] for topic in TOPIC_TO_DIR}
    last_flush = time.time()
    try:
        while True:
            for msg in consumer.consume(num_messages=BATCH_SIZE, timeout=1.0):
                if msg.error():
                    logger.warning("Consumer error: %s", msg.error())
                    continue
                buffers[msg.topic()].append(msg.value().decode("utf-8"))

            pending = sum(len(lines) for lines in buffers.values())
            if pending and (pending >= BATCH_SIZE or time.time() - last_flush >= FLUSH_INTERVAL):
                try:
                    flush(consumer, buffers)
                except Exception:
                    logger.exception("Failed to write batch to HDFS, will retry")
                    time.sleep(5)
                    continue
                last_flush = time.time()
            elif not pending:
                last_flush = time.time()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
