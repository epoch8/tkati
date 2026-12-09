"""The DLQ envelope: what a rejected row is wrapped in, whatever the backend.

Every record has these fields, in this order:

    time        when the failure happened (UTC)
    event       the row that failed
    error       why it failed, in full
    error_kind  the class of failure, to group by: e.g. `376 CANNOT_PARSE_UUID`
    node        {name, group, instance}: which node, consumer group and process
    stage       parse | transform | produce: which step failed
    source      {type, broker, topic}: where the row was read from
    target      {type, host, port, database, table}: where it was being written
    metadata    a JSON object for anything else; `{}` when there is nothing

`node`, `source` and `target` are null when not known, e.g. for a producer
built directly rather than from node settings, or `target` for a failure
before production. Their shapes are fixed here, so every backend writes the
same schema rather than one inferred from whatever context was passed.
`metadata` is the one free-form field: it has no fixed shape, so it is a
nested object only in JSON, and JSON text in Arrow and ClickHouse. Anything
that becomes a common filter belongs in a typed field instead.

Design doc: design-docs/2026-12-08-dlq-envelope.md.
"""

import socket
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Literal

import orjson
import pyarrow as pa

type Stage = Literal["parse", "transform", "produce"]


@dataclass(frozen=True, slots=True)
class DlqNode:
    name: str
    group: str
    instance: str


@dataclass(frozen=True, slots=True)
class DlqSource:
    type: str
    broker: str
    topic: str


@dataclass(frozen=True, slots=True)
class DlqTarget:
    type: str
    host: str
    port: int
    database: str
    table: str


@dataclass(frozen=True, slots=True)
class DlqContext:
    """Where a failure happened, the same for every row a producer rejects.

    `metadata` is written as the envelope's `metadata`; it must be
    JSON-serializable.
    """

    node: DlqNode | None = None
    source: DlqSource | None = None
    target: DlqTarget | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def with_target(self, target: DlqTarget) -> "DlqContext":
        return replace(self, target=target)


def node_identity(name: str | None, group: str) -> DlqNode:
    """`name` defaults to the consumer group; the instance is the hostname,
    which is the pod name under Kubernetes."""
    return DlqNode(name=name or group, group=group, instance=socket.gethostname())


NODE_TYPE = pa.struct(
    [("name", pa.string()), ("group", pa.string()), ("instance", pa.string())]
)
SOURCE_TYPE = pa.struct(
    [("type", pa.string()), ("broker", pa.string()), ("topic", pa.string())]
)
TARGET_TYPE = pa.struct(
    [
        ("type", pa.string()),
        ("host", pa.string()),
        ("port", pa.int64()),
        ("database", pa.string()),
        ("table", pa.string()),
    ]
)


def as_dict(part: DlqNode | DlqSource | DlqTarget | None) -> dict[str, Any] | None:
    return asdict(part) if part is not None else None


def iso_time(time: datetime) -> str:
    """`time` in UTC, ISO 8601 with milliseconds and a `Z` suffix."""
    text = time.astimezone(UTC).isoformat(timespec="milliseconds")
    return text.replace("+00:00", "Z")


def metadata_json(context: DlqContext) -> str:
    return orjson.dumps(dict(context.metadata)).decode()


def dlq_envelope_table(
    data: pa.Table,
    *,
    time: datetime,
    error: str,
    error_kind: str,
    stage: Stage,
    context: DlqContext,
) -> pa.Table:
    """One envelope per row of `data`, as Arrow, with nested fields, and
    `metadata` as JSON text."""
    n = len(data)

    def repeat(value: Any, type: pa.DataType) -> pa.Array:
        return pa.array([value] * n, type=type)

    return pa.table(
        {
            "time": repeat(iso_time(time), pa.string()),
            # Preserve UInt64, timestamps and nested column types:
            # re-inferring them from data.to_pylist() can overflow.
            "event": data.to_struct_array(),
            "error": repeat(error, pa.string()),
            "error_kind": repeat(error_kind, pa.string()),
            "node": repeat(as_dict(context.node), NODE_TYPE),
            "stage": repeat(stage, pa.string()),
            "source": repeat(as_dict(context.source), SOURCE_TYPE),
            "target": repeat(as_dict(context.target), TARGET_TYPE),
            "metadata": repeat(metadata_json(context), pa.string()),
        }
    )
