"""Produtor idempotente de CSVs para Apache Kafka com contrato Avro."""

import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
logger = logging.getLogger("KafkaCSVProducer")

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
CSV_DIR = os.getenv("CSV_DIR", "./data")
CHUNK_SIZE = 5_000


@dataclass(frozen=True)
class TopicMapping:
    topic: str
    partition_key_field: str


TOPIC_MAP: dict[str, TopicMapping] = {
    "olist_orders_dataset.csv": TopicMapping("olist.raw.orders", "order_id"),
    "olist_order_items_dataset.csv": TopicMapping("olist.raw.order_items", "order_id"),
    "olist_order_payments_dataset.csv": TopicMapping("olist.raw.order_payments", "order_id"),
    "olist_order_reviews_dataset.csv": TopicMapping("olist.raw.order_reviews", "review_id"),
    "olist_customers_dataset.csv": TopicMapping("olist.raw.customers", "customer_id"),
    "olist_products_dataset.csv": TopicMapping("olist.raw.products", "product_id"),
    "olist_sellers_dataset.csv": TopicMapping("olist.raw.sellers", "seller_id"),
    "olist_geolocation_dataset.csv": TopicMapping("olist.raw.geolocation", "geolocation_zip_code_prefix"),
    "product_category_name_translation.csv": TopicMapping("olist.raw.category_translation", "product_category_name"),
}


def _build_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BROKERS,
        "client.id": "olist-avro-producer",
        "enable.idempotence": True,
        "acks": "all",
        "retries": 10,
        "retry.backoff.ms": 200,
        "max.in.flight.requests.per.connection": 5,
        "compression.type": "zstd",
        "linger.ms": 20,
        "batch.size": 65_536,
    })


def _on_delivery(err, msg) -> None:
    if err is not None:
        logger.error("Falha na entrega → %s [part=%s]: %s", msg.topic(), msg.partition(), err)


def _send_to_dlq(
    producer: Producer,
    dlq_serializer: AvroSerializer,
    source_topic: str,
    source_file: str,
    partition_key: str | None,
    raw_record: dict,
    exc: Exception,
) -> None:
    dlq_topic = f"{source_topic}.dlq"
    envelope = {
        "source_topic": source_topic,
        "source_file": source_file,
        "partition_key": partition_key,
        "raw_payload": json.dumps(raw_record, ensure_ascii=False),
        "error_type": type(exc).__name__,
        "error_message": str(exc),
        "failed_at_ms": int(time.time() * 1000),
    }
    ctx = SerializationContext(dlq_topic, MessageField.VALUE)
    try:
        producer.produce(
            topic=dlq_topic,
            key=source_file.encode("utf-8"),
            value=dlq_serializer(envelope, ctx),
        )
    except Exception as dlq_exc:
        logger.critical("Falha ao enviar para DLQ '%s': %s", dlq_topic, dlq_exc)


def produce_file(
    producer: Producer,
    file_path: Path,
    mapping: TopicMapping,
    value_serializer: AvroSerializer,
    dlq_serializer: AvroSerializer,
) -> tuple[int, int]:
    ctx = SerializationContext(mapping.topic, MessageField.VALUE)
    total_sent, total_dlq = 0, 0

    for chunk_idx, chunk in enumerate(
        pd.read_csv(file_path, chunksize=CHUNK_SIZE, dtype=str, keep_default_na=False)
    ):
        for _, row in chunk.iterrows():
            record = row.to_dict()
            record["_source_file"] = file_path.name
            partition_key = str(record.get(mapping.partition_key_field, "")).strip() or None
            try:
                if not partition_key:
                    raise ValueError(f"Chave '{mapping.partition_key_field}' ausente ou vazia.")
                producer.produce(
                    topic=mapping.topic,
                    key=partition_key.encode("utf-8"),
                    value=value_serializer(record, ctx),
                    on_delivery=_on_delivery,
                )
                total_sent += 1
            except Exception as exc:
                _send_to_dlq(producer, dlq_serializer, mapping.topic, file_path.name, partition_key, record, exc)
                total_dlq += 1
        producer.poll(0)
        logger.info("%s — chunk %d processado (%d msgs).", file_path.name, chunk_idx + 1, len(chunk))

    return total_sent, total_dlq


def main() -> None:
    from src.schemas.registry import build_dlq_serializer, build_serializer, get_registry_client, register_all

    register_all(get_registry_client())
    dlq_serializer = build_dlq_serializer()
    producer = _build_producer()

    csv_files = list(Path(CSV_DIR).glob("*.csv"))
    if not csv_files:
        logger.warning("Nenhum CSV encontrado em '%s'.", CSV_DIR)
        return

    total_sent_all, total_dlq_all = 0, 0
    for file_path in sorted(csv_files):
        mapping = TOPIC_MAP.get(file_path.name)
        if not mapping:
            continue
        sent, dlq = produce_file(producer, file_path, mapping, build_serializer(mapping.topic), dlq_serializer)
        total_sent_all += sent
        total_dlq_all += dlq
        logger.info("%-50s → %-35s  enviados=%-6d  dlq=%d", file_path.name, mapping.topic, sent, dlq)

    producer.flush(timeout=120)
    logger.info("Ingestão concluída — enviados: %d | DLQ: %d", total_sent_all, total_dlq_all)


if __name__ == "__main__":
    main()
