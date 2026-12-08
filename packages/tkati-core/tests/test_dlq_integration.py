"""Real Kafka -> ClickHouse pipelines with Kafka or ClickHouse as the DLQ.

Uses the same localhost Redpanda and ClickHouse services as package CI.
"""

import time
from collections.abc import Generator
from contextlib import ExitStack
from datetime import UTC, datetime

import clickhouse_connect as ch
import clickhouse_connect.driver as ch_driver
import orjson
import pyarrow as pa
import pytest
from confluent_kafka import Consumer, Producer
from tkati_core import Batch, PipelinedNode, SyncNode
from tkati_core._native import encode_arrow
from tkati_core.clickhouse.settings import (
    ClickHouseConnectionSettings,
    ClickHouseOutputSettings,
    ClickHouseTableSettings,
)
from tkati_core.kafka.settings import KafkaInputSettings, KafkaOutputSettings
from tkati_core.metrics import MetricsSettings
from tkati_core.settings import NodeSettings, PipelineSettings


@pytest.fixture
def dlq_tables(
    run_id: str,
) -> Generator[
    tuple[ch_driver.Client, ClickHouseOutputSettings, ClickHouseOutputSettings]
]:
    connection = ClickHouseConnectionSettings(
        host="localhost", port=8123, password="default"
    )
    output = ClickHouseOutputSettings(
        connection=connection,
        table=ClickHouseTableSettings(name=f"dlq_primary_{run_id}"),
        dlq_split_factor=2,
    )
    dlq = ClickHouseOutputSettings(
        connection=connection,
        table=ClickHouseTableSettings(name=f"dlq_envelopes_{run_id}"),
    )
    with ExitStack() as cleanup:
        client = ch.get_client(
            host=connection.host,
            port=connection.port,
            username=connection.user,
            password=connection.password,
            autogenerate_session_id=False,
        )
        cleanup.callback(client.close)
        client.command(
            f"CREATE TABLE {output.table.name} (id UUID, value Int64) "
            "ENGINE = MergeTree ORDER BY id"
        )
        cleanup.callback(client.command, f"DROP TABLE {output.table.name}")
        client.command(
            f"CREATE TABLE {dlq.table.name} "
            "(event String, error String, time DateTime DEFAULT now(), metadata String) "
            "ENGINE = MergeTree ORDER BY time"
        )
        cleanup.callback(client.command, f"DROP TABLE {dlq.table.name}")
        yield client, output, dlq


@pytest.mark.parametrize("node_cls", [SyncNode, PipelinedNode])
@pytest.mark.parametrize("dlq_kind", ["kafka-json", "kafka-arrow", "clickhouse"])
def test_rejected_event_round_trips_through_real_dlq(
    node_cls: type[SyncNode] | type[PipelinedNode],
    dlq_kind: str,
    input_settings: KafkaInputSettings,
    output_settings: KafkaOutputSettings,
    kafka_input_topic: str,
    kafka_output_topic: str,
    raw_producer: Producer,
    raw_consumer: Consumer,
    dlq_tables: tuple[
        ch_driver.Client, ClickHouseOutputSettings, ClickHouseOutputSettings
    ],
) -> None:
    client, output, ch_dlq = dlq_tables
    kafka_dlq = output_settings.model_copy(
        update={
            "topic": output_settings.topic.model_copy(
                update={
                    "format": "arrow-batch" if dlq_kind == "kafka-arrow" else "json"
                }
            )
        }
    )
    settings = NodeSettings(
        input=input_settings,
        output=output,
        dlq=ch_dlq if dlq_kind == "clickhouse" else kafka_dlq,
        metrics=MetricsSettings(enabled=False),
        pipeline=PipelineSettings(read_ahead=1),
    )
    events = [
        {"id": "11111111-1111-1111-1111-111111111111", "value": 1},
        {"id": "not-a-uuid", "value": 2},
        {"id": "22222222-2222-2222-2222-222222222222", "value": 3},
    ]
    for event in events:
        raw_producer.produce(kafka_input_topic, value=orjson.dumps(event))
    assert raw_producer.flush(10) == 0

    started = datetime.now(UTC)
    deadline = time.monotonic() + 30
    rows_seen = 0
    with node_cls.from_settings(settings) as node:
        for event in node.consume_arrow():
            assert time.monotonic() < deadline, "timed out reading the input"
            if isinstance(event, Batch):
                node.done(event, output_arrow=event.data)
                rows_seen += len(event.data)
                if rows_seen == len(events):
                    node.stop()
    finished = datetime.now(UTC)
    assert rows_seen == len(events)

    result = client.query(
        f"SELECT toString(id), value FROM {output.table.name} ORDER BY id"
    )
    assert result.result_rows == [(events[0]["id"], 1), (events[2]["id"], 3)]

    if dlq_kind == "clickhouse":
        result = client.query(
            f"SELECT event, error, toUnixTimestamp(time), metadata FROM {ch_dlq.table.name}"
        )
        assert len(result.result_rows) == 1
        event_json, error, timestamp, metadata_json = result.result_rows[0]
        record = {
            "event": orjson.loads(event_json),
            "error": error,
            "time": timestamp,
            "metadata": orjson.loads(metadata_json),
        }
        assert int(started.timestamp()) <= timestamp <= int(finished.timestamp())
    else:
        raw_consumer.subscribe([kafka_output_topic])
        message = None
        deadline = time.monotonic() + 15
        while message is None and time.monotonic() < deadline:
            message = raw_consumer.poll(1)
        assert message is not None, "no message delivered to the Kafka DLQ"
        assert message.error() is None
        payload = message.value()
        assert payload is not None
        if dlq_kind == "kafka-arrow":
            table = pa.ipc.open_stream(payload).read_all()
            assert len(table) == 1
            payload = encode_arrow(table).payloads()[0]
        record = orjson.loads(payload)
        assert record["time"].endswith("Z")
        timestamp = datetime.fromisoformat(record["time"]).astimezone(UTC)
        assert started.replace(microsecond=0) <= timestamp <= finished

    assert set(record) == {"event", "error", "time", "metadata"}
    assert record["event"] == events[1]
    assert "376" in record["error"]
    assert record["metadata"] == {
        "source": {
            "type": "kafka",
            "broker": input_settings.connection.broker,
            "topic": kafka_input_topic,
        },
        "target": {
            "type": "clickhouse",
            "host": output.connection.host,
            "port": output.connection.port,
            "database": output.table.database,
            "table": output.table.name,
        },
    }
