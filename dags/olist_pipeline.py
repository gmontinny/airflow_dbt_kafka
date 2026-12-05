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

from airflow.sdk import dag, task

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt_olist")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt_olist")
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9093")
DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/work-dir/data")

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
    max_active_runs=1,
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
        from src.producer_csv_kafka import produce_directory

        total_sent, total_dlq = produce_directory(DATA_DIR)
        logger.info("Produção concluída — enviados: %d | DLQ: %d", total_sent, total_dlq)
        return {"total_sent": total_sent, "total_dlq": total_dlq}

    @task(task_id="stream_to_bronze")
    def stream_to_bronze() -> dict:
        """Consome os dados disponíveis no Kafka antes de iniciar o dbt."""
        sys.path.insert(0, "/opt/airflow")
        from src.stream_kafka_to_bronze import run_bronze_available_now

        return run_bronze_available_now()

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
            raise RuntimeError(f"dbt test falhou:\n{result.stderr}")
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
