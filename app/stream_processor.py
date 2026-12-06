"""Потоковая обработка (Faust): фильтрация запрещённых товаров.

shop-products --(товар не в списке запрещённых)--> products-filtered
banned-products --> таблица banned_products (changelog-топик в Kafka)
"""
import logging
import sys

import faust

from common import (
    BANNED_PRODUCTS_TOPIC, BOOTSTRAP_SERVERS, FILTERED_PRODUCTS_TOPIC, SHOP_PRODUCTS_TOPIC, setup_logging, ssl_context,
)

setup_logging()
logger = logging.getLogger("stream-processor")

APP_ID = "product-filter"  # на этот префикс выданы ACL для топиков/групп Faust


class BannedAction(faust.Record, serializer="json"):
    action: str
    product_id: str
    reason: str = ""
    ts: str = ""


app = faust.App(
    APP_ID,
    broker=[f"kafka://{server.strip()}" for server in BOOTSTRAP_SERVERS.split(",")],
    broker_credentials=ssl_context(),
    topic_replication_factor=3,
    topic_partitions=3,
    store="memory://",
)

shop_products_topic = app.topic(SHOP_PRODUCTS_TOPIC, key_type=str, value_serializer="json")
banned_products_topic = app.topic(BANNED_PRODUCTS_TOPIC, key_type=str, value_type=BannedAction)
filtered_products_topic = app.topic(FILTERED_PRODUCTS_TOPIC, key_type=str, value_serializer="json")

# product_id -> причина запрета
banned_products = app.Table("banned_products", key_type=str, value_type=str, default=None, partitions=3)


@app.agent(banned_products_topic)
async def update_banned_products(stream):
    async for action in stream:
        if action.action == "add":
            banned_products[action.product_id] = action.reason or "banned"
            logger.info("Product banned: product_id=%s, reason=%r", action.product_id, action.reason)
        elif action.action == "remove":
            if banned_products.get(action.product_id) is not None:
                del banned_products[action.product_id]
            logger.info("Product unbanned: product_id=%s", action.product_id)
        else:
            logger.error("Unknown action %r for product_id=%s", action.action, action.product_id)


@app.agent(shop_products_topic)
async def filter_products(stream):
    async for event in stream.events():
        product = event.value
        product_id = str(product.get("product_id"))
        reason = banned_products.get(product_id)
        if reason is not None:
            logger.warning("Product filtered out: product_id=%s, name=%r, reason=%r",
                           product_id, product.get("name"), reason)
            continue

        await filtered_products_topic.send(key=product_id, value=product)
        logger.info("Product allowed: product_id=%s, name=%r", product_id, product.get("name"))


if __name__ == "__main__":
    sys.argv = [sys.argv[0], "worker", "-l", "info"]
    app.main()
