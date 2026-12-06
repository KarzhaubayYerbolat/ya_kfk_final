"""CLI управления списком запрещённых товаров.

Список хранится в compacted-топике banned-products (key = product_id),
Faust-приложение строит по нему таблицу и фильтрует товары.

Примеры:
    python banned_cli.py add 12348 --reason "электронные сигареты"
    python banned_cli.py remove 12348
    python banned_cli.py list
    python banned_cli.py load /data/banned_products.json
"""
import argparse
import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Producer

from common import (
    BANNED_PRODUCTS_TOPIC, delivery_report, producer_config, read_topic_to_end, setup_logging, ssl_config,
)

setup_logging()
logger = logging.getLogger("banned-cli")


def send_actions(actions):
    producer = Producer(producer_config())
    callback = delivery_report(logger)
    for action in actions:
        action["ts"] = datetime.now(timezone.utc).isoformat()
        producer.produce(
            topic=BANNED_PRODUCTS_TOPIC,
            key=action["product_id"],
            value=json.dumps(action, ensure_ascii=False).encode("utf-8"),
            callback=callback,
        )
    producer.flush(30)


def current_list():
    banned = {}
    for msg in read_topic_to_end(ssl_config(), BANNED_PRODUCTS_TOPIC):
        record = json.loads(msg.value())
        if record.get("action") == "add":
            banned[record["product_id"]] = record
        else:
            banned.pop(record["product_id"], None)
    return banned


def main():
    parser = argparse.ArgumentParser(description="Управление списком запрещённых товаров")
    sub = parser.add_subparsers(dest="command", required=True)

    add = sub.add_parser("add", help="запретить товар")
    add.add_argument("product_id")
    add.add_argument("--reason", default="")

    remove = sub.add_parser("remove", help="разрешить товар")
    remove.add_argument("product_id")

    sub.add_parser("list", help="показать список запрещённых товаров")

    load = sub.add_parser("load", help="загрузить список из JSON-файла")
    load.add_argument("file")

    args = parser.parse_args()

    if args.command == "add":
        send_actions([{"action": "add", "product_id": args.product_id, "reason": args.reason}])
    elif args.command == "remove":
        send_actions([{"action": "remove", "product_id": args.product_id}])
    elif args.command == "load":
        with open(args.file, encoding="utf-8") as f:
            items = json.load(f)
        send_actions([{"action": "add", "product_id": str(i["product_id"]), "reason": i.get("reason", "")}
                      for i in items])
    elif args.command == "list":
        banned = current_list()
        print(f"Запрещённых товаров: {len(banned)}")
        for product_id, record in sorted(banned.items()):
            print(f"  {product_id}\t{record.get('reason', '')}")


if __name__ == "__main__":
    main()
