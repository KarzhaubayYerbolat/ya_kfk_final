"""CLIENT API (эмуляция) — команды терминала.

    python client_api.py --user user_1 search "умные часы"
    python client_api.py --user user_1 recommend

Каждый запрос клиента отправляется в топик client-queries (основной кластер),
откуда Kafka Connect сохраняет его в хранилище, а MirrorMaker 2 — дублирует во
второй кластер для аналитики.
Поиск выполняется по хранилищу отфильтрованных товаров (/storage/products.jsonl,
его наполняет Kafka Connect). Рекомендации читаются из топика recommendations
второго кластера (их пишет Spark-аналитика).
"""
import argparse
import json
import logging
import os
from datetime import datetime, timezone

from confluent_kafka import Producer

from common import (
    CLIENT_QUERIES_TOPIC, RECOMMENDATIONS_TOPIC, SECONDARY_BOOTSTRAP_SERVERS, STORAGE_DIR, delivery_report,
    producer_config, read_topic_to_end, setup_logging,
)

setup_logging()
logger = logging.getLogger("client-api")

POPULAR_KEY = "__popular__"


def send_query_event(event):
    event["ts"] = datetime.now(timezone.utc).isoformat()
    producer = Producer(producer_config())
    producer.produce(
        topic=CLIENT_QUERIES_TOPIC,
        key=event["user_id"],
        value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        callback=delivery_report(logger),
    )
    producer.flush(30)


def load_products():
    """Товары из хранилища (последняя версия по product_id)."""
    path = os.path.join(STORAGE_DIR, "products.jsonl")
    products = {}
    if not os.path.exists(path):
        logger.warning("Storage file %s not found yet", path)
        return products
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                product = json.loads(line)
                products[str(product["product_id"])] = product
    return products


def search(user_id, query):
    found = [p for p in load_products().values() if query.lower() in p["name"].lower()]
    send_query_event({
        "user_id": user_id,
        "action": "search",
        "query": query,
        "result_ids": [p["product_id"] for p in found],
    })
    print(f"Найдено товаров по запросу {query!r}: {len(found)}")
    for p in found:
        print(f"  [{p['product_id']}] {p['name']} — {p['price']['amount']} {p['price']['currency']}"
              f" ({p['category']}, магазин {p['store_id']}, в наличии {p['stock']['available']})")


def recommend(user_id):
    send_query_event({"user_id": user_id, "action": "recommend"})

    latest = {}
    for msg in read_topic_to_end({"bootstrap.servers": SECONDARY_BOOTSTRAP_SERVERS}, RECOMMENDATIONS_TOPIC):
        if msg.value() is not None:
            latest[msg.key().decode()] = json.loads(msg.value())

    rec = latest.get(user_id) or latest.get(POPULAR_KEY)
    if rec is None:
        print("Рекомендаций пока нет — аналитика ещё не отработала.")
        return
    kind = "персональные" if rec["user_id"] == user_id else "популярные товары"
    print(f"Рекомендации для {user_id} ({kind}, рассчитаны {rec['generated_at']}):")
    for item in rec["products"]:
        print(f"  [{item['product_id']}] {item['name']} — {item['category']}")


def main():
    parser = argparse.ArgumentParser(description="CLIENT API")
    parser.add_argument("--user", default="user_1", help="идентификатор клиента")
    sub = parser.add_subparsers(dest="command", required=True)
    search_parser = sub.add_parser("search", help="поиск товара по названию")
    search_parser.add_argument("query")
    sub.add_parser("recommend", help="персональные рекомендации")
    args = parser.parse_args()

    if args.command == "search":
        search(args.user, args.query)
    else:
        recommend(args.user)


if __name__ == "__main__":
    main()
