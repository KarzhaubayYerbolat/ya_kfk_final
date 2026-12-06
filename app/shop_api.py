"""SHOP API (эмуляция): читает товары магазинов из JSON-файла и отправляет их в Kafka."""
import json
import logging
import os
import time

from confluent_kafka import Producer

from common import SHOP_PRODUCTS_TOPIC, delivery_report, producer_config, setup_logging

setup_logging()
logger = logging.getLogger("shop-api")

PRODUCTS_FILE = os.getenv("PRODUCTS_FILE", "/data/products.json")
START_DELAY = int(os.getenv("START_DELAY", "0"))


def main():
    if START_DELAY:
        logger.info("Waiting %s seconds before sending products", START_DELAY)
        time.sleep(START_DELAY)

    with open(PRODUCTS_FILE, encoding="utf-8") as f:
        products = json.load(f)

    producer = Producer(producer_config())
    callback = delivery_report(logger)
    logger.info("Sending %d products from %s to topic %s", len(products), PRODUCTS_FILE, SHOP_PRODUCTS_TOPIC)

    for product in products:
        try:
            producer.produce(
                topic=SHOP_PRODUCTS_TOPIC,
                key=str(product["product_id"]),
                value=json.dumps(product, ensure_ascii=False).encode("utf-8"),
                callback=callback,
            )
            producer.poll(0)
        except Exception:
            logger.exception("Error producing product %s", product.get("product_id"))

    remaining = producer.flush(30)
    if remaining:
        logger.error("%d messages were not delivered", remaining)
        raise SystemExit(1)
    logger.info("All products sent")


if __name__ == "__main__":
    main()
