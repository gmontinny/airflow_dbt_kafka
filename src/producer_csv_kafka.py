"""Produtor idempotente de CSVs para Apache Kafka com contrato Avro."""

import hashlib
import io
import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
logger = logging.getLogger("KafkaCSVProducer")

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
CSV_DIR = os.getenv("CSV_DIR", "./data")
CHUNK_SIZE = 5_000
CHECKPOINT_TOPIC = "olist.producer.checkpoints"
CHECKPOINT_TIMEOUT = 120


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


def _build_producer(transactional_id: str | None = None) -> Producer:
    config = {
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
    }
    if transactional_id is not None:
        config["transactional.id"] = transactional_id
    return Producer(config)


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
    on_delivery=None,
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
    producer.produce(
        topic=dlq_topic,
        key=source_file.encode("utf-8"),
        value=dlq_serializer(envelope, ctx),
        on_delivery=on_delivery,
    )


def _checkpoint_key(file_path: Path, mapping: TopicMapping, digest: str) -> bytes:
    return json.dumps([mapping.topic, file_path.name, digest], ensure_ascii=False, separators=(',', ':')).encode("utf-8")


def _transactional_id(file_path: Path, mapping: TopicMapping) -> str:
    identity = json.dumps([mapping.topic, file_path.name], ensure_ascii=False, separators=(',', ':'))
    return "olist-csv-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _read_checkpoint(key: bytes) -> int | None:
    identity = json.loads(key)[:2]
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": "olist-checkpoint-reader",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
    })
    try:
        partition = TopicPartition(CHECKPOINT_TOPIC, 0)
        low, high = consumer.get_watermark_offsets(partition, timeout=CHECKPOINT_TIMEOUT, cached=False)
        consumer.assign([TopicPartition(CHECKPOINT_TOPIC, 0, low)])
        deadline = time.monotonic() + CHECKPOINT_TIMEOUT
        offset = None
        other_version = False

        def result():
            if offset is None and other_version:
                raise RuntimeError("Versão alterada do arquivo possui checkpoint anterior")
            return offset

        if low == high:
            return result()
        while time.monotonic() < deadline:
            msg = consumer.poll(min(1.0, max(0.0, deadline - time.monotonic())))
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    if msg.offset() >= high:
                        return result()
                    continue
                raise RuntimeError(f"Falha ao ler checkpoints: {msg.error()}")
            try:
                checkpoint_identity = json.loads(msg.key())
                if not isinstance(checkpoint_identity, list) or len(checkpoint_identity) != 3:
                    raise ValueError("chave inválida")
            except (TypeError, ValueError, UnicodeDecodeError) as exc:
                raise RuntimeError("Chave de checkpoint inválida") from exc
            if checkpoint_identity[:2] == identity:
                if msg.value() is None:
                    raise RuntimeError("Checkpoint removido; publicação segura impossível")
                value = json.loads(msg.value())
                rows = value["rows"]
                if type(rows) is not int or rows < 0:
                    raise ValueError("Checkpoint inválido")
                if checkpoint_identity == json.loads(key):
                    offset = rows
                else:
                    other_version = True
            if msg.offset() + 1 >= high:
                return result()
        raise TimeoutError("Leitura de checkpoint não alcançou o fim estável")
    finally:
        consumer.close()


def _assert_topics_never_used(mapping: TopicMapping) -> None:
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": "olist-checkpoint-reader",
        "enable.auto.commit": False,
    })
    try:
        metadata = consumer.list_topics(timeout=CHECKPOINT_TIMEOUT)
        for topic in (mapping.topic, f"{mapping.topic}.dlq"):
            info = metadata.topics.get(topic)
            if info is None or info.error or not info.partitions:
                raise RuntimeError(f"Metadados indisponíveis para {topic}")
            for partition, partition_info in info.partitions.items():
                if getattr(partition_info, "error", None):
                    raise RuntimeError(f"Metadados indisponíveis para {topic}[{partition}]")
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=CHECKPOINT_TIMEOUT, cached=False
                )
                if low != 0 or high != 0:
                    raise RuntimeError(f"Tópico {topic}[{partition}] possui histórico; publicação recusada")
    finally:
        consumer.close()


def produce_file(
    file_path: Path,
    mapping: TopicMapping,
    value_serializer: AvroSerializer,
    dlq_serializer: AvroSerializer,
) -> tuple[int, int]:
    """Publica uma cópia imutável com produtor transacional dedicado por arquivo."""
    file_path = Path(file_path)
    before = file_path.stat()
    data = file_path.read_bytes()
    after = file_path.stat()
    if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns) or len(data) != after.st_size:
        raise RuntimeError("Arquivo alterado durante a leitura")
    key = _checkpoint_key(file_path, mapping, hashlib.sha256(data).hexdigest())
    transactional = _build_producer(_transactional_id(file_path, mapping))
    transactional.init_transactions(CHECKPOINT_TIMEOUT)
    committed = _read_checkpoint(key)
    if committed is None:
        _assert_topics_never_used(mapping)
        committed = 0
    ctx = SerializationContext(mapping.topic, MessageField.VALUE)
    total_sent, total_dlq, rows_seen = 0, 0, 0

    for chunk in pd.read_csv(io.BytesIO(data), chunksize=CHUNK_SIZE, dtype=str, keep_default_na=False):
        start = rows_seen
        rows_seen += len(chunk)
        if rows_seen <= committed:
            continue
        chunk = chunk.iloc[max(0, committed - start):]
        errors = []

        def delivered(err, msg):
            if err is not None:
                errors.append(err)

        sent, dlq = 0, 0
        transactional.begin_transaction()
        try:
            for _, row in chunk.iterrows():
                record = row.to_dict()
                record["_source_file"] = file_path.name
                partition_key = str(record.get(mapping.partition_key_field, "")).strip() or None
                try:
                    if not partition_key:
                        raise ValueError(f"Chave '{mapping.partition_key_field}' ausente ou vazia.")
                    value = value_serializer(record, ctx)
                except Exception as exc:
                    _send_to_dlq(transactional, dlq_serializer, mapping.topic, file_path.name, partition_key, record, exc, delivered)
                    dlq += 1
                else:
                    transactional.produce(topic=mapping.topic, key=partition_key.encode("utf-8"), value=value, on_delivery=delivered)
                    sent += 1
                transactional.poll(0)
            transactional.produce(topic=CHECKPOINT_TOPIC, partition=0, key=key,
                                  value=json.dumps({"rows": rows_seen}).encode("utf-8"), on_delivery=delivered)
            remaining = transactional.flush(CHECKPOINT_TIMEOUT)
            if remaining or errors:
                raise RuntimeError(f"Falha de entrega: pendentes={remaining}, erros={errors}")
            transactional.commit_transaction(CHECKPOINT_TIMEOUT)
        except Exception:
            try:
                transactional.abort_transaction(CHECKPOINT_TIMEOUT)
            except Exception:
                logger.exception("Falha ao abortar transação")
            raise
        total_sent += sent
        total_dlq += dlq
    if committed > rows_seen:
        raise RuntimeError("Checkpoint excede o número de linhas do arquivo")
    return total_sent, total_dlq


def produce_directory(csv_dir: str | Path = CSV_DIR) -> tuple[int, int]:
    """Publica arquivos mapeados; retorna contagens desta execução."""
    from src.schemas.registry import build_dlq_serializer, build_serializer

    dlq_serializer = build_dlq_serializer()
    sent_total, dlq_total = 0, 0
    for file_path in sorted(Path(csv_dir).glob("*.csv")):
        mapping = TOPIC_MAP.get(file_path.name)
        if mapping is not None:
            sent, dlq = produce_file(file_path, mapping, build_serializer(mapping.topic), dlq_serializer)
            sent_total += sent
            dlq_total += dlq
    return sent_total, dlq_total


def main() -> None:
    from src.schemas.registry import get_registry_client, register_all

    register_all(get_registry_client())
    total_sent_all, total_dlq_all = produce_directory(CSV_DIR)
    logger.info("Ingestão concluída — enviados: %d | DLQ: %d", total_sent_all, total_dlq_all)


if __name__ == "__main__":
    main()
