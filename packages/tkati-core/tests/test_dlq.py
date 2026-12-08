"""Rejected rows keep their data and diagnostics across the two DLQ backends."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal
from unittest.mock import MagicMock, patch

import clickhouse_connect.driver.exceptions as ch_exc
import orjson
import pyarrow as pa
import pytest
from tkati_core import Batch, DeliveryError, PipelinedNode, SyncNode
from tkati_core._native import encode_arrow
from tkati_core.clickhouse.producer import ClickhouseProducer
from tkati_core.clickhouse.settings import (
    ClickHouseConnectionSettings,
    ClickHouseOutputSettings,
    ClickHouseTableSettings,
)
from tkati_core.kafka.producer import KafkaProducer
from tkati_core.kafka.settings import (
    KafkaInputSettings,
    KafkaOutputSettings,
)
from tkati_core.metrics import MetricsSettings
from tkati_core.producer import build_producer
from tkati_core.settings import NodeSettings, PipelineSettings
from tkati_core.testing import MemoryConsumer, MemoryProducer

_FAILURE_TIME = datetime(2026, 12, 8, 12, 34, 56, 789123, tzinfo=UTC)
_RETRY_SLEEP = "tkati_core.clickhouse.producer._insert_with_retry.retry.sleep"


def _data_error(message: str = "bad row rejected") -> ch_exc.DatabaseError:
    return ch_exc.DatabaseError(message, code=376, name="CANNOT_PARSE_UUID")


@pytest.mark.parametrize("dlq_kind", ["kafka-json", "kafka-arrow", "clickhouse"])
def test_rejected_row_keeps_its_types_error_time_and_metadata(dlq_kind: str) -> None:
    """Use the real codecs: Python inference used to overflow large UInt64 values."""
    data = pa.table(
        {
            "uid": ["good", "bad", "also-good"],
            "u64": pa.array([1, 2**64 - 1, 3], type=pa.uint64()),
            "decimal": pa.array(
                [Decimal("1.23"), Decimal("12345678901234567890.12"), None],
                type=pa.decimal128(22, 2),
            ),
            "time": pa.array([0, 1_700_000_000_123, None], type=pa.timestamp("ms")),
            "error": [None, "an event field", None],
            "metadata": [{"original": None}, {"original": "данные 🎉"}, None],
            "nested": [[1], [2, None], []],
        }
    )
    metadata = {
        "source": {"type": "kafka", "broker": "source:9092", "topic": "input"},
        "target": {"type": "clickhouse", "host": "primary", "port": 8443},
        "extra": {"labels": ["x", None], "attempt": 1},
    }
    client = MagicMock()

    def insert(table, arrow_table, settings):
        if "bad" in arrow_table.column("uid").to_pylist():
            raise _data_error(
                "batch rejected" if len(arrow_table) > 1 else "bad row rejected"
            )

    client.insert_arrow.side_effect = insert
    native = MagicMock()
    dlq_client = MagicMock()
    with patch("tkati_core.kafka.producer.NativeProducer", return_value=native):
        if dlq_kind == "clickhouse":
            dlq = ClickhouseProducer(dlq_client, "dead_letters")
        else:
            dlq = KafkaProducer(
                {"bootstrap.servers": "unused:9092"},
                "dead_letters",
                format="json" if dlq_kind == "kafka-json" else "arrow-batch",
            )
        producer = ClickhouseProducer(
            client, "events", dlq, split_factor=2, dlq_metadata=metadata
        )
        with patch("tkati_core.clickhouse.producer.datetime") as clock:
            clock.now.return_value = _FAILURE_TIME
            producer.produce_arrow(data)
        clock.now.assert_called_once_with(UTC)

    event_json = encode_arrow(data.slice(1, 1)).payloads()[0]
    if dlq_kind == "clickhouse":
        dlq_client.insert_arrow.assert_called_once()
        sent = dlq_client.insert_arrow.call_args.kwargs["arrow_table"]
        record = sent.to_pylist()[0]
        assert record["event"].encode() == event_json
        record["event"] = orjson.loads(record["event"])
        record["metadata"] = orjson.loads(record["metadata"])
        assert record["time"] == _FAILURE_TIME.replace(microsecond=0)
        assert sent.schema.field("time").type == pa.timestamp("s", tz="UTC")
    else:
        native.enqueue.assert_called_once()
        native.flush.assert_called_once()
        payloads = native.enqueue.call_args.args[0].payloads()
        assert len(payloads) == 1
        if dlq_kind == "kafka-arrow":
            sent = pa.ipc.open_stream(payloads[0]).read_all()
            assert sent.schema.field("event").type == pa.struct(data.schema)
            payload = encode_arrow(sent).payloads()[0]
        else:
            payload = payloads[0]
        assert b'"event":' + event_json in payload
        record = orjson.loads(payload)
        assert record["time"] == "2026-12-08T12:34:56.789Z"

    assert set(record) == {"event", "error", "time", "metadata"}
    assert record["event"] == orjson.loads(event_json)
    assert record["event"]["u64"] == 2**64 - 1
    assert record["error"] == "bad row rejected [code 376 CANNOT_PARSE_UUID]"
    assert record["metadata"] == metadata


def test_direct_construction_defaults_to_empty_metadata() -> None:
    client = MagicMock()
    client.insert_arrow.side_effect = _data_error()
    dlq = MemoryProducer()
    producer = ClickhouseProducer(client, "events", dlq)

    producer.produce_pylist([{"uid": "bad"}])

    assert len(dlq.sent) == 1
    sent = dlq.sent[0]
    assert isinstance(sent, pa.Table)
    record = orjson.loads(encode_arrow(sent).payloads()[0])
    assert record["event"] == {"uid": "bad"}
    assert record["metadata"] == {}
    assert dlq.flushes == 1
    assert all(stats is None for stats in dlq.stats_seen)


@pytest.mark.parametrize("backend", ["kafka", "clickhouse"])
def test_json_metadata_does_not_require_an_arrow_schema(backend: str) -> None:
    metadata = {"extra": [1, "mixed", None, {"counter": 2**64 - 1}]}
    native = MagicMock()
    client = MagicMock()
    with patch("tkati_core.kafka.producer.NativeProducer", return_value=native):
        producer = (
            KafkaProducer({"bootstrap.servers": "unused:9092"}, "dlq")
            if backend == "kafka"
            else ClickhouseProducer(client, "dlq")
        )
        producer.produce_dlq(
            pa.table({"uid": ["bad"]}),
            error="rejected",
            error_time=_FAILURE_TIME,
            metadata=metadata,
        )
    if backend == "kafka":
        record = orjson.loads(native.enqueue.call_args.args[0].payloads()[0])
        assert record["metadata"] == metadata
    else:
        sent = client.insert_arrow.call_args.kwargs["arrow_table"].to_pylist()[0]
        assert orjson.loads(sent["metadata"]) == metadata


@pytest.mark.parametrize("node_cls", [SyncNode, PipelinedNode])
def test_settings_supply_the_source_and_failed_target_without_credentials(
    node_cls: type[SyncNode] | type[PipelinedNode],
    input_settings: KafkaInputSettings,
    output_settings: KafkaOutputSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    input_settings.config["sasl.password"] = "source-secret"
    output = ClickHouseOutputSettings(
        connection=ClickHouseConnectionSettings(
            host="primary.example",
            port=8443,
            user="private-user",
            password="target-secret",
        ),
        table=ClickHouseTableSettings(database="soax", name="events"),
    )
    client = MagicMock()
    client.insert_arrow.side_effect = _data_error()
    consumer = MemoryConsumer([[{"uid": "bad"}]])
    dlq = MemoryProducer()

    def build(settings, dlq_producer=None, **kwargs):
        if settings.type == "kafka":
            return dlq
        return build_producer(settings, dlq_producer, **kwargs)

    monkeypatch.setattr("tkati_core.node.build_consumer", lambda _: consumer)
    monkeypatch.setattr("tkati_core.node.build_producer", build)
    monkeypatch.setattr(
        "tkati_core.clickhouse.producer.ch.get_client", lambda **_: client
    )
    settings = NodeSettings(
        input=input_settings,
        output=output,
        dlq=output_settings,
        metrics=MetricsSettings(enabled=False),
        pipeline=PipelineSettings(read_ahead=0),
    )
    node = node_cls.from_settings(settings)
    consumer.on_exhausted = node.stop
    with node:
        for event in node.consume_pylist():
            if isinstance(event, Batch):
                node.done(event, output_pylist=event.data)

    assert consumer.commits == [0]
    assert consumer.rewinds == []
    assert len(dlq.sent) == 1
    sent = dlq.sent[0]
    assert isinstance(sent, pa.Table)
    record = sent.to_pylist()[0]
    assert record["metadata"] == {
        "source": {
            "type": "kafka",
            "broker": input_settings.connection.broker,
            "topic": input_settings.topic.name,
        },
        "target": {
            "type": "clickhouse",
            "host": "primary.example",
            "port": 8443,
            "database": "soax",
            "table": "events",
        },
    }
    assert "secret" not in orjson.dumps(record["metadata"]).decode()


@pytest.mark.parametrize("node_cls", [SyncNode, PipelinedNode])
@pytest.mark.parametrize(
    "backend,operation",
    [("kafka", "enqueue"), ("kafka", "flush"), ("clickhouse", "insert")],
)
def test_dlq_failure_rewinds_without_committing(
    node_cls: type[SyncNode] | type[PipelinedNode],
    backend: str,
    operation: str,
) -> None:
    client = MagicMock()
    client.insert_arrow.side_effect = _data_error()
    dlq_client = MagicMock()
    native = MagicMock()
    if backend == "kafka":
        failure = DeliveryError("DLQ unavailable")
        getattr(native, operation).side_effect = failure
    else:
        failure = ch_exc.OperationalError("DLQ unavailable")
        dlq_client.insert_arrow.side_effect = failure

    with patch("tkati_core.kafka.producer.NativeProducer", return_value=native):
        dlq = (
            KafkaProducer({"bootstrap.servers": "unused:9092"}, "dead_letters")
            if backend == "kafka"
            else ClickhouseProducer(dlq_client, "dead_letters")
        )
        producer = ClickhouseProducer(client, "events", dlq)
        consumer = MemoryConsumer([pa.table({"uid": ["bad"]})])
        node = node_cls(consumer, producer, batch_size=1, batch_timeout_sec=0, dlq=dlq)
        consumer.on_exhausted = node.stop

        def run() -> None:
            with node:
                for event in node.consume_arrow():
                    if isinstance(event, Batch):
                        node.done(event, output_arrow=event.data)

        with patch(_RETRY_SLEEP), pytest.raises(type(failure), match="DLQ unavailable"):
            run()

    assert consumer.commits == []
    assert consumer.rewinds == [0]
    assert consumer.closed


@pytest.mark.parametrize("format", ["json", "arrow-batch"])
def test_dlq_time_is_normalized_to_utc(format: Literal["json", "arrow-batch"]) -> None:
    native = MagicMock()
    with patch("tkati_core.kafka.producer.NativeProducer", return_value=native):
        producer = KafkaProducer(
            {"bootstrap.servers": "unused:9092"}, "dlq", format=format
        )
        producer.produce_dlq(
            pa.table({"uid": ["bad"]}),
            error="rejected",
            error_time=datetime.fromisoformat("2026-12-08T14:34:56.789123+02:00"),
            metadata={},
        )
    payload = native.enqueue.call_args.args[0].payloads()[0]
    if format == "arrow-batch":
        payload = encode_arrow(pa.ipc.open_stream(payload).read_all()).payloads()[0]
    assert orjson.loads(payload)["time"] == "2026-12-08T12:34:56.789Z"


@pytest.mark.parametrize("node_cls", [SyncNode, PipelinedNode])
@pytest.mark.parametrize("format", ["json", "arrow-batch"])
def test_real_kafka_dlq_delivery_timeout_does_not_commit(
    node_cls: type[SyncNode] | type[PipelinedNode],
    format: Literal["json", "arrow-batch"],
) -> None:
    """An untracked native flush settles failed messages without raising."""
    client = MagicMock()
    client.insert_arrow.side_effect = _data_error()
    dlq = KafkaProducer(
        {
            "bootstrap.servers": "127.0.0.1:1",
            "message.timeout.ms": 1000,
            "socket.timeout.ms": 1000,
        },
        "unreachable-dlq",
        format=format,
    )
    consumer = MemoryConsumer([pa.table({"uid": ["bad"]})])
    producer = ClickhouseProducer(client, "events", dlq)
    node = node_cls(consumer, producer, batch_size=1, batch_timeout_sec=0, dlq=dlq)
    consumer.on_exhausted = node.stop

    def run() -> None:
        with node:
            for event in node.consume_arrow():
                if isinstance(event, Batch):
                    node.done(event, output_arrow=event.data)

    with pytest.raises(DeliveryError):
        run()

    assert consumer.commits == []
    assert consumer.rewinds == [0]
