"""Criação idempotente de tópicos Kafka para o pipeline Olist."""

import logging
import os
import time
from dataclasses import dataclass, field

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
logger = logging.getLogger("KafkaTopicSetup")

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
_7_DAYS_MS = str(7 * 24 * 60 * 60 * 1000)
_30_DAYS_MS = str(30 * 24 * 60 * 60 * 1000)


@dataclass
class TopicConfig:
    name: str
    partitions: int
    replication_factor: int = 1
    config: dict[str, str] = field(default_factory=dict)


def _event_topic(name: str, partitions: int) -> TopicConfig:
    return TopicConfig(name=name, partitions=partitions, config={
        "cleanup.policy": "delete", "retention.ms": _7_DAYS_MS,
        "min.insync.replicas": "1", "compression.type": "producer",
    })


def _dimension_topic(name: str) -> TopicConfig:
    return TopicConfig(name=name, partitions=2, config={
        "cleanup.policy": "compact", "min.compaction.lag.ms": str(60 * 60 * 1000),
        "min.insync.replicas": "1", "compression.type": "producer",
    })


def _dlq_topic(name: str) -> TopicConfig:
    return TopicConfig(name=name, partitions=1, config={
        "cleanup.policy": "delete", "retention.ms": _30_DAYS_MS,
        "min.insync.replicas": "1", "compression.type": "producer",
    })


TOPICS: list[TopicConfig] = [
    TopicConfig(name="olist.producer.checkpoints", partitions=1, config={
        "cleanup.policy": "compact", "min.insync.replicas": "1",
    }),
    _event_topic("olist.raw.orders", 4),
    _event_topic("olist.raw.order_items", 4),
    _event_topic("olist.raw.order_payments", 4),
    _event_topic("olist.raw.order_reviews", 2),
    _dimension_topic("olist.raw.customers"),
    _dimension_topic("olist.raw.products"),
    _dimension_topic("olist.raw.sellers"),
    _dimension_topic("olist.raw.geolocation"),
    TopicConfig(name="olist.raw.category_translation", partitions=1, config={
        "cleanup.policy": "compact", "min.insync.replicas": "1", "compression.type": "producer",
    }),
    _dlq_topic("olist.raw.orders.dlq"),
    _dlq_topic("olist.raw.order_items.dlq"),
    _dlq_topic("olist.raw.order_payments.dlq"),
    _dlq_topic("olist.raw.order_reviews.dlq"),
    _dlq_topic("olist.raw.customers.dlq"),
    _dlq_topic("olist.raw.products.dlq"),
    _dlq_topic("olist.raw.sellers.dlq"),
    _dlq_topic("olist.raw.geolocation.dlq"),
    _dlq_topic("olist.raw.category_translation.dlq"),
]


def _wait_for_broker(admin: AdminClient, retries: int = 12, delay: float = 5.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            admin.list_topics(timeout=5)
            return
        except KafkaException as exc:
            logger.warning("Tentativa %d/%d — broker não disponível: %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError(f"Broker '{KAFKA_BROKERS}' não respondeu após {retries} tentativas.")


def main() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BROKERS})
    _wait_for_broker(admin)

    new_topics = [
        NewTopic(t.name, num_partitions=t.partitions, replication_factor=t.replication_factor, config=t.config)
        for t in TOPICS
    ]
    results = admin.create_topics(new_topics)

    created, skipped, failed = 0, 0, 0
    for topic_name, future in results.items():
        try:
            future.result()
            logger.info("✓ Criado: %s", topic_name)
            created += 1
        except Exception as exc:
            if "already exists" in str(exc).lower() or "topic_already_exists" in str(exc).lower():
                skipped += 1
            else:
                logger.error("✗ Falha em '%s': %s", topic_name, exc)
                failed += 1

    logger.info("Resumo: %d criados, %d já existiam, %d falhas.", created, skipped, failed)
    if failed:
        raise SystemExit(1)

    from src.schemas.registry import get_registry_client, register_all
    register_all(get_registry_client())


if __name__ == "__main__":
    main()
