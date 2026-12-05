import sys
import types
from unittest.mock import MagicMock

import pytest

from src import stream_kafka_to_bronze as bronze


@pytest.fixture
def spark_setup(monkeypatch):
    spark = MagicMock()
    builder = MagicMock()
    builder.remote.return_value.getOrCreate.return_value = spark
    sql = types.ModuleType("pyspark.sql")
    sql.SparkSession = types.SimpleNamespace(builder=builder)
    functions = types.ModuleType("pyspark.sql.functions")
    functions.col = MagicMock()
    functions.expr = MagicMock()
    functions.current_timestamp = MagicMock()
    avro = types.ModuleType("pyspark.sql.avro.functions")
    avro.from_avro = MagicMock()
    types_module = types.ModuleType("pyspark.sql.types")
    types_module.StringType = MagicMock()
    for name, module in {
        "pyspark": types.ModuleType("pyspark"),
        "pyspark.sql": sql,
        "pyspark.sql.functions": functions,
        "pyspark.sql.avro": types.ModuleType("pyspark.sql.avro"),
        "pyspark.sql.avro.functions": avro,
        "pyspark.sql.types": types_module,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(bronze, "TABLE_MAP", {"topic1": "table1", "topic2": "table2"})
    monkeypatch.setattr(bronze, "_make_schemas", lambda: {
        "topic1": types.SimpleNamespace(fields=[]),
        "topic2": types.SimpleNamespace(fields=[]),
    })
    monkeypatch.setattr(bronze, "_fetch_avro_schema", lambda topic: "schema")
    monkeypatch.setattr(bronze, "_ensure_bronze_table", lambda *args: None)
    return spark


def stream_writer(spark):
    reader = spark.readStream.format.return_value
    for _ in range(5):
        reader = reader.option.return_value
    parsed = reader.load.return_value.select.return_value.select.return_value
    return parsed.writeStream.format.return_value.outputMode.return_value


def test_waits_for_any_stream_failure(spark_setup):
    error = RuntimeError("second stream failed")
    spark_setup.streams.awaitAnyTermination.side_effect = error
    with pytest.raises(RuntimeError, match="second stream failed"):
        bronze.main()
    spark_setup.streams.awaitAnyTermination.assert_called_once_with()


def test_finite_streams_wait_for_all(spark_setup):
    writer = stream_writer(spark_setup).trigger.return_value.option.return_value
    first, second = MagicMock(), MagicMock()
    writer.toTable.side_effect = [first, second]
    assert bronze.run_bronze_available_now() == {"streams": 2}
    stream_writer(spark_setup).trigger.assert_any_call(availableNow=True)
    first.awaitTermination.assert_called_once_with()
    second.awaitTermination.assert_called_once_with()


def test_stream_reads_only_committed_records_and_fails_on_data_loss(spark_setup):
    bronze.run_bronze_available_now()
    reader = spark_setup.readStream.format.return_value
    options = []
    for _ in range(5):
        options.extend(call.args for call in reader.option.call_args_list)
        reader = reader.option.return_value
    assert ("kafka.isolation.level", "read_committed") in options
    assert ("failOnDataLoss", "true") in options


def test_finite_stream_failure_is_propagated_and_queries_stopped(spark_setup):
    writer = stream_writer(spark_setup).trigger.return_value.option.return_value
    first, second = MagicMock(), MagicMock()
    second.awaitTermination.side_effect = RuntimeError("stream failed")
    writer.toTable.side_effect = [first, second]
    with pytest.raises(RuntimeError, match="stream failed"):
        bronze.run_bronze_available_now()
    first.stop.assert_called_once_with()
    second.stop.assert_called_once_with()


def test_stops_started_stream_when_later_start_fails(spark_setup, monkeypatch):
    query = MagicMock()
    writer = stream_writer(spark_setup).trigger.return_value.option.return_value
    writer.toTable.return_value = query

    def fetch(topic):
        if topic == "topic2":
            raise RuntimeError("registry unavailable")
        return "schema"
    monkeypatch.setattr(bronze, "_fetch_avro_schema", fetch)
    with pytest.raises(RuntimeError, match="registry unavailable"):
        bronze.main()
    query.stop.assert_called_once_with()