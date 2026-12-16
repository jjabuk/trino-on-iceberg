"""Sail writes the shop's tables: the first engine, and the one that owns them.

lakehouse.shop.events       one row per event, the first delivery of each `event_id`
lakehouse.shop.orders       one row per order
lakehouse.shop.order_items  one row per order line
lakehouse.shop.products     one row per product, with its category

Each load drops the tables (with their files) and writes them again from the daily files,
so it can run any number of times. Money is `DECIMAL(18,2)`, times are `TIMESTAMP` in UTC.
"""

from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from trino_on_iceberg.engines import CATALOG

SCHEMA = f"{CATALOG}.shop"
DATA = "/data"  # the files, as the Sail server sees them

TABLES = {
    "events": """event_id STRING, event_type STRING, occurred_at TIMESTAMP,
        received_at TIMESTAMP, arrived_on DATE, cookie_id STRING, user_id BIGINT,
        country STRING, device STRING, page_type STRING, product_id BIGINT, quantity BIGINT,
        is_bot BOOLEAN""",
    "orders": """order_id BIGINT, user_id BIGINT, cookie_id STRING,
        order_total DECIMAL(18,2), created_at TIMESTAMP""",
    "order_items": """order_id BIGINT, line_no BIGINT, product_id BIGINT, quantity BIGINT,
        unit_price DECIMAL(18,2)""",
    "products": "product_id BIGINT, category STRING, list_price DECIMAL(18,2)",
}

EVENT_FILES = """event_id STRING, event_type STRING, event_ts TIMESTAMP, server_ts TIMESTAMP,
    cookie_id STRING, user_id BIGINT, country STRING, device STRING, user_agent STRING,
    page_type STRING, page_url STRING, product_id BIGINT, quantity BIGINT,
    utm_campaign STRING, dt DATE"""
BOT_AGENT = "bot|crawler|spider|curl|python-requests"


def _read(spark: SparkSession, path: str, schema: str):
    # A directory with `dt=<day>` subdirectories: `dt` comes from their names. Sail 0.8
    # reads nothing from a glob in the middle of a path, so the directory it is.
    return spark.read.schema(schema).json(f"{DATA}/{path}")


def events(spark: SparkSession):
    first = Window.partitionBy("event_id").orderBy("server_ts", "dt")
    return (
        _read(spark, "clickstream", EVENT_FILES)
        .withColumn("_n", F.row_number().over(first))
        .where("_n = 1")
        .select(
            "event_id",
            "event_type",
            F.least("event_ts", "server_ts").alias("occurred_at"),
            F.col("server_ts").alias("received_at"),
            F.col("dt").alias("arrived_on"),
            "cookie_id",
            "user_id",
            "country",
            "device",
            "page_type",
            "product_id",
            "quantity",
            (F.col("cookie_id").isNull() | F.lower("user_agent").rlike(BOT_AGENT)).alias("is_bot"),
        )
    )


def orders(spark: SparkSession):
    schema = (
        "order_id BIGINT, user_id BIGINT, cookie_id STRING, total_cents BIGINT, "
        "created_at TIMESTAMP, dt DATE"
    )
    return _read(spark, "shop/orders", schema).select(
        "order_id",
        "user_id",
        "cookie_id",
        (F.col("total_cents") / 100).cast("decimal(18,2)").alias("order_total"),
        "created_at",
    )


def order_items(spark: SparkSession):
    schema = (
        "order_id BIGINT, line_no BIGINT, product_id BIGINT, quantity BIGINT, "
        "unit_price_cents BIGINT, dt DATE"
    )
    return _read(spark, "shop/order_items", schema).select(
        "order_id",
        "line_no",
        "product_id",
        "quantity",
        (F.col("unit_price_cents") / 100).cast("decimal(18,2)").alias("unit_price"),
    )


def products(spark: SparkSession):
    items = spark.read.schema("product_id BIGINT, category_id BIGINT, price_cents BIGINT").json(
        f"{DATA}/shop/products.jsonl"
    )
    categories = spark.read.schema("category_id BIGINT, slug STRING").json(
        f"{DATA}/shop/categories.jsonl"
    )
    return items.join(categories, "category_id").select(
        "product_id",
        F.col("slug").alias("category"),
        (F.col("price_cents") / 100).cast("decimal(18,2)").alias("list_price"),
    )


READERS = {"events": events, "orders": orders, "order_items": order_items, "products": products}


def load(spark: SparkSession) -> dict[str, int]:
    """Drop and write the four tables; return their row counts."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
    counts = {}
    for name, ddl in TABLES.items():
        table = f"{SCHEMA}.{name}"
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"CREATE TABLE {table} ({ddl}) USING iceberg")
        READERS[name](spark).writeTo(table).append()
        counts[name] = spark.table(table).count()
    return counts
