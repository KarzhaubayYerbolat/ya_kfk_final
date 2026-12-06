"""Аналитика на Spark: Data Lake (HDFS) -> расчёт рекомендаций -> топик Kafka.

Входные данные (их пишет hdfs-consumer из второго кластера Kafka):
  hdfs:///data/products        — товары после фильтрации
  hdfs:///data/client-queries  — запросы клиентов

Логика (упрощённая, создание рекомендаций выходит за рамки курса):
  1. Поисковые запросы сопоставляются с товарами по вхождению строки в название.
  2. Для каждого пользователя определяется самая интересная ему категория.
  3. Рекомендации = топ-N товаров этой категории по популярности (число попаданий
     в поиск) и наличию на складе.
  4. Дополнительно считается общий топ популярных товаров (key = __popular__).
Результат записывается в compacted-топик recommendations второго кластера.
"""
import json
import logging
import os
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("spark-analytics")

HDFS_URL = os.getenv("HDFS_URL", "hdfs://namenode:8020")
PRODUCTS_PATH = f"{HDFS_URL}/data/products"
QUERIES_PATH = f"{HDFS_URL}/data/client-queries"
BOOTSTRAP_SERVERS = os.getenv("SECONDARY_BOOTSTRAP_SERVERS", "kafka-b1:29092,kafka-b2:29092,kafka-b3:29092")
RECOMMENDATIONS_TOPIC = os.getenv("RECOMMENDATIONS_TOPIC", "recommendations")
TOP_N = int(os.getenv("TOP_N", "3"))
INTERVAL = int(os.getenv("ANALYTICS_INTERVAL", "60"))
POPULAR_KEY = "__popular__"


def read_json(spark, path):
    try:
        return spark.read.json(path)
    except Exception as exc:  # каталога ещё нет или он пуст
        logger.info("No data at %s yet: %s", path, str(exc).splitlines()[0])
        return None


def to_item(row):
    return {"product_id": row["product_id"], "name": row["name"], "category": row["category"]}


def compute(spark):
    products = read_json(spark, PRODUCTS_PATH)
    if products is None:
        return {}
    products = (products
                .select("product_id", "name", "category", F.col("stock.available").alias("available"))
                .dropDuplicates(["product_id"]))

    queries = read_json(spark, QUERIES_PATH)
    if queries is not None and "query" in queries.columns:
        searches = queries.filter((F.col("action") == "search") & F.col("query").isNotNull()) \
                          .select("user_id", "query")
    else:
        searches = spark.createDataFrame([], "user_id string, query string")

    # сопоставление запросов с товарами
    matches = searches.alias("q").join(
        products.alias("p"), F.lower(F.col("p.name")).contains(F.lower(F.col("q.query")))
    ).select(F.col("q.user_id").alias("user_id"), F.col("p.product_id").alias("product_id"),
             F.col("p.category").alias("category"))

    popularity = matches.groupBy("product_id").agg(F.count("*").alias("hits"))
    ranked = products.join(popularity, "product_id", "left").fillna(0, subset=["hits"])

    logger.info("Analytics: products by category")
    products.groupBy("category").count().orderBy(F.desc("count")).show(truncate=False)
    logger.info("Analytics: searches by category")
    matches.groupBy("category").count().orderBy(F.desc("count")).show(truncate=False)

    # любимая категория пользователя
    preferred = (matches.groupBy("user_id", "category").agg(F.count("*").alias("cnt"))
                 .withColumn("rn", F.row_number().over(Window.partitionBy("user_id").orderBy(F.desc("cnt"))))
                 .filter("rn = 1").select("user_id", "category"))

    personal = (preferred.join(ranked, "category")
                .withColumn("rn", F.row_number().over(
                    Window.partitionBy("user_id").orderBy(F.desc("hits"), F.desc("available"))))
                .filter(F.col("rn") <= TOP_N)
                .orderBy("user_id", "rn"))

    result = {}
    for row in personal.collect():
        result.setdefault(row["user_id"], []).append(to_item(row))
    result[POPULAR_KEY] = [to_item(r) for r in
                           ranked.orderBy(F.desc("hits"), F.desc("available")).limit(TOP_N).collect()]
    return result


def publish(producer, recommendations):
    generated_at = datetime.now(timezone.utc).isoformat()
    for user_id, items in recommendations.items():
        value = {"user_id": user_id, "products": items, "generated_at": generated_at}
        producer.send(RECOMMENDATIONS_TOPIC, key=user_id.encode("utf-8"),
                      value=json.dumps(value, ensure_ascii=False).encode("utf-8"))
        logger.info("Recommendation for %s: %s", user_id, [i["product_id"] for i in items])
    producer.flush(30)


def main():
    spark = SparkSession.builder.appName("marketplace-analytics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS.split(","), acks="all", retries=10)
    while True:
        try:
            recommendations = compute(spark)
            if recommendations:
                publish(producer, recommendations)
        except Exception:
            logger.exception("Analytics iteration failed")
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
