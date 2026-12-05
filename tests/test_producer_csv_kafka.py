import importlib
import hashlib
import json
import sys
import types

import pytest


@pytest.fixture
def module(monkeypatch):
    kafka = types.ModuleType("confluent_kafka")
    kafka.Producer = object
    kafka.Consumer = object
    kafka.KafkaError = types.SimpleNamespace(_PARTITION_EOF=-191)
    kafka.TopicPartition = lambda *args: args
    registry = types.ModuleType("confluent_kafka.schema_registry")
    avro = types.ModuleType("confluent_kafka.schema_registry.avro")
    avro.AvroSerializer = object
    serialization = types.ModuleType("confluent_kafka.serialization")
    serialization.MessageField = types.SimpleNamespace(VALUE="value")
    serialization.SerializationContext = lambda *args: args
    for name, value in {
        "confluent_kafka": kafka,
        "confluent_kafka.schema_registry": registry,
        "confluent_kafka.schema_registry.avro": avro,
        "confluent_kafka.serialization": serialization,
    }.items():
        monkeypatch.setitem(sys.modules, name, value)
    sys.modules.pop("src.producer_csv_kafka", None)
    result = importlib.import_module("src.producer_csv_kafka")
    yield result
    sys.modules.pop("src.producer_csv_kafka", None)


class Broker:
    def __init__(self):
        self.records = []
        self.checkpoints = {}
        self.events = []
        self.fail_topic = None
        self.pending = 0

    def producer(self, identity):
        broker = self

        class Producer:
            def init_transactions(self, timeout):
                broker.events.append(("fence", identity))

            def begin_transaction(self):
                self.batch = []

            def produce(self, **kwargs):
                self.batch.append(kwargs)

            def poll(self, timeout):
                pass

            def flush(self, timeout):
                for item in self.batch:
                    error = "delivery failure" if item["topic"] == broker.fail_topic else None
                    item["on_delivery"](error, None)
                return broker.pending

            def commit_transaction(self, timeout):
                for item in self.batch:
                    if item["topic"] == "olist.producer.checkpoints":
                        broker.checkpoints[item["key"]] = json.loads(item["value"])["rows"]
                    else:
                        broker.records.append(item)

            def abort_transaction(self, timeout):
                broker.events.append(("abort", identity))

        return Producer()

    def read(self, key):
        self.events.append(("read", key))
        identity = json.loads(key)[:2]
        if key not in self.checkpoints and any(json.loads(k)[:2] == identity for k in self.checkpoints):
            raise RuntimeError("versão alterada")
        return self.checkpoints.get(key)


@pytest.fixture
def setup(module, monkeypatch, tmp_path):
    broker = Broker()
    monkeypatch.setattr(module, "_build_producer", broker.producer)
    monkeypatch.setattr(module, "_read_checkpoint", broker.read)
    monkeypatch.setattr(module, "_assert_topics_never_used", lambda mapping: None)
    monkeypatch.setattr(module, "CHUNK_SIZE", 2)
    path = tmp_path / "sample.csv"
    path.write_text("id,value\n1,a\n1,a\n2,b\n", encoding="utf-8")
    mapping = module.TopicMapping("events", "id")
    serialize = lambda record, ctx: json.dumps(record).encode()
    return broker, path, mapping, serialize


def test_retry_preserves_duplicate_rows_and_fences_before_read(module, setup):
    broker, path, mapping, serialize = setup
    assert module.produce_file(None, path, mapping, serialize, serialize) == (3, 0)
    assert module.produce_file(None, path, mapping, serialize, serialize) == (0, 0)
    assert len(broker.records) == 3
    assert broker.records[0]["value"] == broker.records[1]["value"]
    assert [event[0] for event in broker.events] == ["fence", "read", "fence", "read"]


@pytest.mark.parametrize("topic,pending", [("events", 0), ("events.dlq", 0), ("olist.producer.checkpoints", 0), (None, 1)])
def test_delivery_or_flush_failure_aborts_without_checkpoint(module, setup, topic, pending):
    broker, path, mapping, serialize = setup
    path.write_text("id,value\n,a\n1,b\n", encoding="utf-8")
    broker.fail_topic, broker.pending = topic, pending
    with pytest.raises(RuntimeError, match="Falha de entrega"):
        module.produce_file(None, path, mapping, serialize, serialize)
    assert not broker.records and not broker.checkpoints
    assert broker.events[-1][0] == "abort"
    broker.fail_topic, broker.pending = None, 0
    assert module.produce_file(None, path, mapping, serialize, serialize) == (1, 1)


def test_partial_resume_and_changed_content(module, setup):
    broker, path, mapping, serialize = setup
    key = module._checkpoint_key(path, mapping, hashlib.sha256(path.read_bytes()).hexdigest())
    broker.checkpoints[key] = 1
    assert module.produce_file(None, path, mapping, serialize, serialize) == (2, 0)
    path.write_text("id,value\n3,c\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="alterada"):
        module.produce_file(None, path, mapping, serialize, serialize)
    assert broker.events[0][1] == broker.events[2][1]


def test_dlq_serialization_error_aborts(module, setup):
    broker, path, mapping, serialize = setup
    path.write_text("id,value\n,a\n", encoding="utf-8")
    def bad(*args):
        raise ValueError("bad dlq")
    with pytest.raises(ValueError, match="bad dlq"):
        module.produce_file(None, path, mapping, serialize, bad)
    assert not broker.checkpoints
    assert broker.events[-1][0] == "abort"


def test_checkpoint_reader_uses_committed_and_scans_to_end(module, monkeypatch):
    key = b'["events", "sample.csv", "hash"]'
    messages = [
        types.SimpleNamespace(error=lambda: None, key=lambda: key, value=lambda: b'{"rows": 4}', offset=lambda: 0),
        types.SimpleNamespace(error=lambda: None, key=lambda: b'["other", "file", "hash"]', value=lambda: b'{"rows": 9}', offset=lambda: 1),
    ]
    class Consumer:
        def __init__(self, config):
            assert config["isolation.level"] == "read_committed"
            assert config["enable.auto.commit"] is False
        def get_watermark_offsets(self, *args, **kwargs):
            return 0, 2
        def assign(self, partitions):
            assert partitions == [(module.CHECKPOINT_TOPIC, 0, 0)]
        def poll(self, timeout):
            return messages.pop(0)
        def close(self):
            pass
    monkeypatch.setattr(module, "Consumer", Consumer)
    assert module._read_checkpoint(key) == 4


def test_snapshot_is_immutable_after_hash(module, setup, monkeypatch):
    broker, path, mapping, serialize = setup
    original = broker.read
    def mutate(key):
        path.write_text("id,value\n9,new\n", encoding="utf-8")
        return original(key)
    monkeypatch.setattr(module, "_read_checkpoint", mutate)
    assert module.produce_file(None, path, mapping, serialize, serialize) == (3, 0)
    assert json.loads(broker.records[0]["value"])["id"] == "1"


def test_file_mutation_during_read_is_rejected(module, setup, monkeypatch):
    broker, path, mapping, serialize = setup
    original = type(path).read_bytes
    def read_and_change(self):
        data = original(self)
        self.write_text("id,value\nchanged,x\n", encoding="utf-8")
        return data
    monkeypatch.setattr(type(path), "read_bytes", read_and_change)
    with pytest.raises(RuntimeError, match="alterado"):
        module.produce_file(None, path, mapping, serialize, serialize)
    assert broker.events == []


def test_fenced_producer_cannot_commit_stale_checkpoint(module, setup, monkeypatch):
    broker, path, mapping, serialize = setup
    make = broker.producer
    def producer(identity):
        instance = make(identity)
        def fenced(timeout):
            raise RuntimeError("fenced")
        instance.commit_transaction = fenced
        return instance
    monkeypatch.setattr(module, "_build_producer", producer)
    with pytest.raises(RuntimeError, match="fenced"):
        module.produce_file(None, path, mapping, serialize, serialize)
    assert not broker.records and not broker.checkpoints
    assert broker.events[-1][0] == "abort"


def test_missing_checkpoint_checks_history_before_publication(module, setup, monkeypatch):
    broker, path, mapping, serialize = setup
    def reject(mapping):
        raise RuntimeError("histórico")
    monkeypatch.setattr(module, "_assert_topics_never_used", reject, raising=False)
    with pytest.raises(RuntimeError, match="histórico"):
        module.produce_file(None, path, mapping, serialize, serialize)
    assert not broker.records and not broker.checkpoints


@pytest.mark.parametrize("topic,watermarks", [("events", (0, 3)), ("events.dlq", (0, 1)), ("events", (5, 5)), ("events.dlq", (7, 7))])
def test_topic_history_including_retention_is_rejected(module, monkeypatch, topic, watermarks):
    class Consumer:
        def __init__(self, config):
            pass
        def list_topics(self, timeout):
            return types.SimpleNamespace(topics={name: types.SimpleNamespace(error=None, partitions={0: object(), 1: object()}) for name in ("events", "events.dlq")})
        def get_watermark_offsets(self, partition, **kwargs):
            return watermarks if partition[:2] == (topic, 1) else (0, 0)
        def close(self):
            pass
    monkeypatch.setattr(module, "Consumer", Consumer)
    with pytest.raises(RuntimeError, match="histórico"):
        module._assert_topics_never_used(module.TopicMapping("events", "id"))


def test_reader_rejects_other_version_even_if_data_empty(module, monkeypatch):
    old = json.dumps(["events", "sample.csv", "old"]).encode()
    new = json.dumps(["events", "sample.csv", "new"]).encode()
    class Consumer:
        def __init__(self, config):
            pass
        def get_watermark_offsets(self, *args, **kwargs):
            return 0, 1
        def assign(self, partitions):
            pass
        def poll(self, timeout):
            return types.SimpleNamespace(error=lambda: None, key=lambda: old, value=lambda: b'{"rows": 1}', offset=lambda: 0)
        def close(self):
            pass
    monkeypatch.setattr(module, "Consumer", Consumer)
    with pytest.raises(RuntimeError, match="alterada"):
        module._read_checkpoint(new)


def test_empty_topics_and_missing_metadata(module, monkeypatch):
    class Consumer:
        topics = {name: types.SimpleNamespace(error=None, partitions={0: object()}) for name in ("events", "events.dlq")}
        def __init__(self, config):
            pass
        def list_topics(self, timeout):
            return types.SimpleNamespace(topics=self.topics)
        def get_watermark_offsets(self, partition, **kwargs):
            return 0, 0
        def close(self):
            pass
    monkeypatch.setattr(module, "Consumer", Consumer)
    mapping = module.TopicMapping("events", "id")
    module._assert_topics_never_used(mapping)
    del Consumer.topics["events.dlq"]
    with pytest.raises(RuntimeError, match="Metadados"):
        module._assert_topics_never_used(mapping)


def test_existing_zero_checkpoint_does_not_require_empty_topics(module, setup, monkeypatch):
    broker, path, mapping, serialize = setup
    key = module._checkpoint_key(path, mapping, hashlib.sha256(path.read_bytes()).hexdigest())
    broker.checkpoints[key] = 0
    def reject(mapping):
        raise AssertionError("verificação indevida")
    monkeypatch.setattr(module, "_assert_topics_never_used", reject)
    assert module.produce_file(None, path, mapping, serialize, serialize) == (3, 0)