"""Pipeline de Streaming: Kafka → Apache Iceberg (Camada Bronze) via Spark Connect."""

import logging
import os

import requests
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
logger = logging.getLogger("SparkStreamingBronze")

SPARK_CONNECT_URL = os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9093")
SCHEMA_REGISTRY_URL = os.getenv("KAFKA_SCHEMA_REGISTRY", "http://schema-registry:8081")
CHECKPOINT_BASE = "s3a://spark-demo/stream-1/checkpoints"
CATALOG = "spark_catalog"
BRONZE_DB = "raw_olist_staging"

# Importações de tipos PySpark apenas para anotações — não causam falha no parse
# pois StructType/StructField são usados apenas dentro de funções chamadas em runtime
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

SCHEMAS: dict[str, StructType] = {
    "olist.raw.orders": StructType([
        StructField("order_id", StringType()), StructField("customer_id", StringType()),
        StructField("order_status", StringType()), StructField("order_purchase_timestamp", StringType()),
        StructField("order_approved_at", StringType()), StructField("order_delivered_carrier_date", StringType()),
        StructField("order_delivered_customer_date", StringType()), StructField("order_estimated_delivery_date", StringType()),
        StructField("_source_file", StringType()),
    ]),
    "olist.raw.customers": StructType([
        StructField("customer_id", StringType()), StructField("customer_unique_id", StringType()),
        StructField("customer_zip_code_prefix", StringType()), StructField("customer_city", StringType()),
        StructField("customer_state", StringType()), StructField("_source_file", StringType()),
    ]),
    "olist.raw.order_items": StructType([
        StructField("order_id", StringType()), StructField("order_item_id", StringType()),
        StructField("product_id", StringType()), StructField("seller_id", StringType()),
        StructField("shipping_limit_date", StringType()), StructField("price", StringType()),
        StructField("freight_value", StringType()), StructField("_source_file", StringType()),
    ]),
    "olist.raw.order_payments": StructType([
        StructField("order_id", StringType()), StructField("payment_sequential", StringType()),
        StructField("payment_type", StringType()), StructField("payment_installments", StringType()),
        StructField("payment_value", StringType()), StructField("_source_file", StringType()),
    ]),
    "olist.raw.order_reviews": StructType([
        StructField("review_id", StringType()), StructField("order_id", StringType()),
        StructField("review_score", StringType()), StructField("review_comment_title", StringType()),
        StructField("review_comment_message", StringType()), StructField("review_creation_date", StringType()),
        StructField("review_answer_timestamp", StringType()), StructField("_source_file", StringType()),
    ]),
    "olist.raw.products": StructType([
        StructField("product_id", StringType()), StructField("product_category_name", StringType()),
        StructField("product_name_lenght", StringType()), StructField("product_description_lenght", StringType()),
        StructField("product_photos_qty", StringType()), StructField("product_weight_g", StringType()),
        StructField("product_length_cm", StringType()), StructField("product_height_cm", StringType()),
        StructField("product_width_cm", StringType()), StructField("_source_file", StringType()),
    ]),
    "olist.raw.sellers": StructType([
        StructField("seller_id", StringType()), StructField("seller_zip_code_prefix", StringType()),
        StructField("seller_city", StringType()), StructField("seller_state", StringType()),
        StructField("_source_file", StringType()),
    ]),
    "olist.raw.geolocation": StructType([
        StructField("geolocation_zip_code_prefix", StringType()), StructField("geolocation_lat", StringType()),
        StructField("geolocation_lng", StringType()), StructField("geolocation_city", StringType()),
        StructField("geolocation_state", StringType()), StructField("_source_file", StringType()),
    ]),
    "olist.raw.category_translation": StructType([
        StructField("product_category_name", StringType()),
        StructField("product_category_name_english", StringType()),
        StructField("_source_file", StringType()),
    ]),
}

TABLE_MAP: dict[str, str] = {
    "olist.raw.orders": "bronze_orders",
    "olist.raw.customers": "bronze_customers",
    "olist.raw.order_items": "bronze_order_items",
    "olist.raw.order_payments": "bronze_order_payments",
    "olist.raw.order_reviews": "bronze_order_reviews",
    "olist.raw.products": "bronze_products",
    "olist.raw.sellers": "bronze_sellers",
    "olist.raw.geolocation": "bronze_geolocation",
    "olist.raw.category_translation": "bronze_category_translation",
}


def _fetch_avro_schema(topic: str) -> str:
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{topic}-value/versions/latest"
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    return resp.json()["schema"]


def _ensure_bronze_table(spark, table: str, schema: StructType) -> None:
    full_table = f"{CATALOG}.{BRONZE_DB}.{table}"
    meta_fields = [
        StructField("kafka_key", StringType()), StructField("kafka_offset", StringType()),
        StructField("kafka_timestamp", StringType()), StructField("ingestion_timestamp", StringType()),
    ]
    cols_ddl = ", ".join(f"`{f.name}` STRING" for f in schema.fields + meta_fields)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{BRONZE_DB}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {full_table} ({cols_ddl})
        USING iceberg
        LOCATION 's3a://warehouse/{BRONZE_DB}/{table}'
    """)
    logger.info("Tabela garantida: %s", full_table)


def main() -> None:
    import time
    from pyspark.sql import SparkSession
    from pyspark.sql.avro.functions import from_avro
    from pyspark.sql.functions import col, current_timestamp, expr

    spark = SparkSession.builder.remote(SPARK_CONNECT_URL).getOrCreate()
    queries = []

    for topic, table in TABLE_MAP.items():
        schema = SCHEMAS[topic]
        avro_schema = _fetch_avro_schema(topic)
        _ensure_bronze_table(spark, table, schema)

        df_raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKERS)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )
        df_parsed = (
            df_raw.select(
                expr("CAST(key AS STRING)").alias("kafka_key"),
                from_avro(expr("substring(value, 6)"), avro_schema).alias("_data"),
                expr("CAST(offset AS STRING)").alias("kafka_offset"),
                expr("CAST(timestamp AS STRING)").alias("kafka_timestamp"),
            )
            .select(
                *[col(f"_data.{f.name}").alias(f.name) for f in schema.fields],
                "kafka_key", "kafka_offset", "kafka_timestamp",
                current_timestamp().cast(StringType()).alias("ingestion_timestamp"),
            )
        )
        query = (
            df_parsed.writeStream.format("iceberg")
            .outputMode("append")
            .trigger(processingTime="15 seconds")
            .option("checkpointLocation", f"{CHECKPOINT_BASE}/{table}")
            .toTable(f"{CATALOG}.{BRONZE_DB}.{table}")
        )
        queries.append(query)
        logger.info("Stream iniciado: %s → %s.%s.%s", topic, CATALOG, BRONZE_DB, table)

    logger.info("%d streams ativos. Aguardando dados...", len(queries))
    queries[0].awaitTermination()


if __name__ == "__main__":
    main()
