"""Registro e resolução de schemas Avro no Confluent Schema Registry."""

import json
import logging
import os
from functools import lru_cache

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient as _SRClient
from confluent_kafka.schema_registry.avro import AvroSerializer

from src.schemas.avro_schemas import DLQ_SCHEMA, TOPIC_SCHEMAS

logger = logging.getLogger(__name__)

SCHEMA_REGISTRY_URL = os.getenv("KAFKA_SCHEMA_REGISTRY", "http://localhost:8081")


def get_registry_client() -> _SRClient:
    return _SRClient({"url": SCHEMA_REGISTRY_URL})


def register_all(client: _SRClient) -> None:
    all_schemas = {**TOPIC_SCHEMAS, "olist.dlq": DLQ_SCHEMA}
    for topic, schema_dict in all_schemas.items():
        subject = f"{topic}-value"
        schema_str = json.dumps(schema_dict)
        schema_id = client.register_schema(subject, Schema(schema_str, "AVRO"))
        logger.info("Schema registrado — subject='%s' id=%d", subject, schema_id)
        try:
            client.set_compatibility(subject_name=subject, level="BACKWARD")
        except Exception as exc:
            logger.warning("Não foi possível configurar compatibilidade em '%s': %s", subject, exc)


@lru_cache(maxsize=32)
def build_serializer(topic: str) -> AvroSerializer:
    schema_dict = TOPIC_SCHEMAS.get(topic)
    if schema_dict is None:
        raise ValueError(f"Schema não encontrado para o tópico '{topic}'.")
    client = get_registry_client()
    return AvroSerializer(
        schema_registry_client=client,
        schema_str=json.dumps(schema_dict),
        to_dict=lambda obj, _ctx: obj,
    )


def build_dlq_serializer() -> AvroSerializer:
    client = get_registry_client()
    return AvroSerializer(
        schema_registry_client=client,
        schema_str=json.dumps(DLQ_SCHEMA),
        to_dict=lambda obj, _ctx: obj,
    )
