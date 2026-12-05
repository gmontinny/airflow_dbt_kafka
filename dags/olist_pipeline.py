"""
DAG: olist_pipeline
Pipeline de dados Olist em arquitetura medalha (Bronze → Silver → Gold).

Fluxo:
  1. setup_kafka_topics   — cria tópicos Kafka + registra schemas Avro
  2. produce_to_kafka      — CSV → Kafka (produtor idempotente Avro)
  3. stream_to_bronze      — Kafka → Iceberg Bronze (Spark Structured Streaming)
  4. dbt_silver            — Bronze → Silver (views dbt via Trino)
  5. dbt_gold              — Silver → Gold (marts incrementais dbt via Trino)
  6. dbt_test              — testes de qualidade dbt

Airflow 3.x: usa @task decorator com TaskFlow API.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt_olist")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt_olist")
SPARK_CONNECT_URL = os.getenv("SPARK_CONNECT_URL", "sc://spark-connect:15002")
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9093")
DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/work-dir/data")
STREAM_DURATION_SECONDS = int(os.getenv("STREAM_DURATION_SECONDS", "60"))

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=30),
}


@dag(
    dag_id="olist_pipeline",
    description="Pipeline Olist: CSV → Kafka → Spark Bronze → dbt Silver/Gold (arquitetura medalha)",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["olist", "kafka", "spark", "dbt", "iceberg", "medalha"],
)
def olist_pipeline():

    @task(task_id="setup_kafka_topics")
    def setup_kafka_topics() -> dict:
        """Cria tópicos Kafka e registra schemas Avro no Schema Registry."""
        sys.path.insert(0, "/opt/airflow")
        from confluent_kafka.admin import AdminClient, NewTopic
        from src.create_kafka_topics import TOPICS, _wait_for_broker
        from src.schemas.registry import get_registry_client, register_all

        admin = AdminClient({"bootstrap.servers": KAFKA_BROKERS})
        _wait_for_broker(admin)

        new_topics = [
            NewTopic(t.name, num_partitions=t.partitions,
                     replication_factor=t.replication_factor, config=t.config)
            for t in TOPICS
        ]
        results = admin.create_topics(new_topics)
        created, skipped = 0, 0
        for _name, future in results.items():
            try:
                future.result()
                created += 1
            except Exception as exc:
                if "already exists" in str(exc).lower():
                    skipped += 1
                else:
                    raise

        register_all(get_registry_client())
        logger.info("Tópicos: %d criados, %d já existiam. Schemas registrados.", created, skipped)
        return {"created": created, "skipped": skipped}

    @task(task_id="produce_to_kafka")
    def produce_to_kafka() -> dict:
        """Produz todos os CSVs para os tópicos Kafka com serialização Avro."""
        sys.path.insert(0, "/opt/airflow")
        from pathlib import Path
        from src.producer_csv_kafka import TOPIC_MAP, _build_producer, produce_file
        from src.schemas.registry import build_dlq_serializer, build_serializer

        producer = _build_producer()
        dlq_serializer = build_dlq_serializer()
        csv_files = list(Path(DATA_DIR).glob("*.csv"))

        total_sent, total_dlq = 0, 0
        for file_path in sorted(csv_files):
            mapping = TOPIC_MAP.get(file_path.name)
            if not mapping:
                continue
            sent, dlq = produce_file(
                producer, file_path, mapping,
                build_serializer(mapping.topic), dlq_serializer,
            )
            total_sent += sent
            total_dlq += dlq
            logger.info("%s → %s: enviados=%d dlq=%d", file_path.name, mapping.topic, sent, dlq)

        producer.flush(timeout=120)
        logger.info("Produção concluída — enviados: %d | DLQ: %d", total_sent, total_dlq)
        return {"total_sent": total_sent, "total_dlq": total_dlq}

    @task(task_id="stream_to_bronze")
    def stream_to_bronze() -> dict:
        """
        Executa Spark Structured Streaming por STREAM_DURATION_SECONDS segundos,
        consumindo todos os tópicos Kafka e gravando em tabelas Iceberg Bronze.
        """
        import time
        sys.path.insert(0, "/opt/airflow")
        from pyspark.sql import SparkSession
        from pyspark.sql.avro.functions import from_avro
        from pyspark.sql.functions import col, current_timestamp, expr
        from pyspark.sql.types import StringType
        from src.stream_kafka_to_bronze import (
            BRONZE_DB, CATALOG, CHECKPOINT_BASE, SCHEMAS, TABLE_MAP,
            _ensure_bronze_table, _fetch_avro_schema,
        )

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
                .trigger(processingTime="10 seconds")
                .option("checkpointLocation", f"{CHECKPOINT_BASE}/{table}")
                .toTable(f"{CATALOG}.{BRONZE_DB}.{table}")
            )
            queries.append(query)
            logger.info("Stream iniciado: %s → %s.%s.%s", topic, CATALOG, BRONZE_DB, table)

        logger.info("Aguardando %ds para consumir mensagens...", STREAM_DURATION_SECONDS)
        time.sleep(STREAM_DURATION_SECONDS)

        for q in queries:
            q.stop()

        logger.info("Streaming Bronze concluído — %d streams processados.", len(queries))
        return {"streams": len(queries), "duration_seconds": STREAM_DURATION_SECONDS}

    @task(task_id="dbt_silver")
    def dbt_silver() -> dict:
        """Executa modelos dbt da camada staging (Silver/views) via Trino → Iceberg."""
        result = subprocess.run(
            ["dbt", "run", "--select", "staging",
             "--profiles-dir", DBT_PROFILES_DIR,
             "--project-dir", DBT_PROJECT_DIR,
             "--vars", "pipeline: streaming"],
            capture_output=True, text=True,
        )
        logger.info(result.stdout)
        if result.returncode != 0:
            raise RuntimeError(f"dbt run staging falhou:\n{result.stderr}")
        return {"status": "ok", "layer": "silver"}

    @task(task_id="dbt_gold")
    def dbt_gold() -> dict:
        """Executa modelos dbt da camada marts (Gold/incremental) via Trino → Iceberg."""
        result = subprocess.run(
            ["dbt", "run", "--select", "marts",
             "--profiles-dir", DBT_PROFILES_DIR,
             "--project-dir", DBT_PROJECT_DIR,
             "--vars", "pipeline: streaming"],
            capture_output=True, text=True,
        )
        logger.info(result.stdout)
        if result.returncode != 0:
            raise RuntimeError(f"dbt run marts falhou:\n{result.stderr}")
        return {"status": "ok", "layer": "gold"}

    @task(task_id="dbt_test")
    def dbt_test() -> dict:
        """Executa testes de qualidade dbt em todas as camadas."""
        result = subprocess.run(
            ["dbt", "test",
             "--profiles-dir", DBT_PROFILES_DIR,
             "--project-dir", DBT_PROJECT_DIR],
            capture_output=True, text=True,
        )
        logger.info(result.stdout)
        if result.returncode != 0:
            logger.warning("dbt test com falhas:\n%s", result.stderr)
        return {"returncode": result.returncode}

    # ── Orquestração ──────────────────────────────────────────────────────────
    t_setup   = setup_kafka_topics()
    t_produce = produce_to_kafka()
    t_bronze  = stream_to_bronze()
    t_silver  = dbt_silver()
    t_gold    = dbt_gold()
    t_test    = dbt_test()

    t_setup >> t_produce >> t_bronze >> t_silver >> t_gold >> t_test


olist_pipeline()
