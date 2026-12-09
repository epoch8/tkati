---
status: IMPLEMENTED
---

# A common DLQ envelope for Kafka and ClickHouse

## Context

`_NodeBase.from_settings` in `tkati_core/node.py` builds a DLQ using the same
`OutputSettings` union as the primary output, so Kafka and ClickHouse are both
supported destinations. Before this change, `_insert_with_dlq_fallback` in
`tkati_core/clickhouse/producer.py` sent the rejected row alone, without the
insertion error, failure time, or route. A ClickHouse DLQ consequently needed
the primary table's schema, which could not collect different kinds of events.

Several nodes can read the same topic (an EL node and a dedup node, say), and
several replicas run each node. A DLQ record therefore has to say which node,
consumer group and process rejected it, not only which topic it came from.
Failures can also happen at different steps: parsing the input, a node's
transform, or producing to the output. Today only the last of these reaches the
DLQ (ClickHouse data errors); the others rewind or drop the batch. The record
format should distinguish them from the start, so routing them later is not
another schema migration.

The current error classification and delivery guarantees are documented in
`design-docs/2026-09-28-clickhouse-error-classification.md` and
`design-docs/2026-10-28-clickhouse-insert-deduplication.md`.

The DLQ is read for two things: checking whether new kinds of error have
appeared anywhere in the system, and finding one node's errors, grouped by
kind. Both need a groupable error class and a node name that can be filtered
on without parsing JSON.

## Goal

Done when:

- Every rejected row reaches its DLQ as `time, event, error, error_kind, node,
  stage, source, target, metadata`, in that order, with a fixed schema on every
  backend.
- `time` records the failure, rather than DLQ arrival time.
- `event` contains the row that was attempted, after any transformation.
- `error` describes that individual row's rejection, including its server code.
- `error_kind` is a low-cardinality class to group by, such as
  `376 CANNOT_PARSE_UUID`.
- `node` identifies the node name, consumer group and instance (host/pod).
- `stage` says which step failed: `parse`, `transform` or `produce`.
- `source` and `target` describe the input and the failed primary output,
  without credentials.
- `metadata` holds any further context as a JSON object, `{}` when empty.
- In ClickHouse, "new error kinds" and "one node's errors by kind" are plain
  `GROUP BY` queries on columns, without JSON functions.
- Kafka and ClickHouse DLQs accept the envelope and failures cannot commit the
  source batch.

Non-goals:

- Routing parse or transform failures to the DLQ. Only `produce` is emitted
  today; the field reserves the contract.
- Exact counts: delivery is at-least-once, so one failure can appear twice.
- An Orb integration or a new node API for external service failures.
- Changing the error classifier, retry policy, split tokens, or commit policy.
- Recovering the original Kafka payload before transformations or decoding.
- Automatically migrating external ClickHouse tables.

## Approach

Keep rejection policy in the primary ClickHouse producer. Give every producer
a concrete `produce_dlq` method so the receiving backend owns its representation
of the same logical envelope. Preserve the rejected Arrow row's types instead
of inferring them again from Python values; inference can overflow a large
`UInt64`.

Describe everything an operator filters or groups on with typed, top-level
fields, and keep one free-form `metadata` object for the rest. The first
version put route context in an open dictionary whose Arrow type was inferred
from its contents: the schema changed with the keys passed, mixed-type values
failed to encode, no key was guaranteed, and in ClickHouse the fields an
operator filters on were hidden inside one JSON string. Now `metadata` is a
nested object only in Kafka JSON and JSON text everywhere else, so it cannot
change a schema, and
whatever becomes a common filter is promoted to a typed field.

`error` keeps the full message, which contains the offending value and so has
one distinct value per bad row; `error_kind` is the class to group by.

In ClickHouse, `node`, `source` and `target` are named tuples rather than JSON
text: `node.name` is a real column that can lead the sort key, and the
producer inserts the same Arrow structs every backend uses.

## Design

### Envelope

`tkati_core/dlq.py` defines the envelope once:

| Field | Meaning | Kafka JSON / Arrow IPC | ClickHouse |
|---|---|---|---|
| `time` | failure time | ISO 8601 UTC, ms, `Z` | `DateTime` (seconds, UTC) |
| `event` | the rejected row | nested object / struct | JSON `String` |
| `error` | the row's full error | string | `String` |
| `error_kind` | error class | string | `LowCardinality(String)` |
| `node` | `{name, group, instance}` | object / struct, or null | named `Tuple` |
| `stage` | `parse` \| `transform` \| `produce` | string | `LowCardinality(String)` |
| `source` | `{type, broker, topic}` | object / struct, or null | named `Tuple` |
| `target` | `{type, host, port, database, table}` | object / struct, or null | named `Tuple` |
| `metadata` | anything else | object / JSON text | JSON `String` |

`DlqNode`, `DlqSource` and `DlqTarget` are frozen dataclasses, grouped with
`metadata` in a `DlqContext` whose parts may be `None` when unknown. Arrow IPC
uses the declared `NODE_TYPE`, `SOURCE_TYPE` and `TARGET_TYPE` structs and
JSON text for `metadata`, so the schema is the same whatever context is
present. Unknown parts are `null`; ClickHouse tuples cannot be nullable
without a non-default server setting, so there they arrive as empty values
(`''`, `0`).

`error_kind` comes from the failure: `<code> <NAME>` for a ClickHouse error,
the exception's type name otherwise (`_error_kind` in
`tkati_core/clickhouse/producer.py`).

`Producer.produce_dlq(data, *, error, error_kind, error_time, stage, context)`
emits one envelope per input row. The default (`dlq_envelope_table`) keeps the
original Arrow columns as the `event` struct. The Kafka JSON override embeds
native-encoded events using `orjson.Fragment`, so numeric precision does not
depend on Python or Arrow type inference, and nests `metadata` as an object.
`ClickhouseProducer.produce_dlq` sends the same Arrow envelope, replacing
`event` with its JSON text and `time` with an explicit UTC `timestamp[s]`. The
receiving table is:

```sql
CREATE TABLE traffic_event_dlq (
    time DateTime DEFAULT now(),
    event String,
    error String,
    error_kind LowCardinality(String),
    node Tuple(name String, group String, instance String),
    stage LowCardinality(String),
    source Tuple(type String, broker String, topic String),
    target Tuple(type String, host String, port Int64, database String, table String),
    metadata String
) ENGINE = MergeTree ORDER BY (node.name, time);
```

### Where the context comes from

- `node`: `[node] name` in settings (`NodeIdentitySettings`), defaulting to
  the input's `consumer.group_id`; `group` is that group id; `instance` is
  `socket.gethostname()`, the pod name under Kubernetes. The name lives in a
  section so a stray `NAME` environment variable cannot set it.
- `source`: the Kafka input's type, broker and topic.
- `target`: `ClickhouseProducer.from_output_settings` adds the failed primary
  output's type, host, integer port, database and table, never the DLQ's own.
- `metadata`: `DlqContext.metadata`, empty unless a caller sets it; it must be
  JSON-serializable.

`_NodeBase.from_settings` builds the `DlqContext` with `node` and `source` and
passes it through `build_producer(..., dlq_context=...)`. Direct construction
without context leaves all three null; constructing from output settings alone
supplies only `target`. No connection passwords or Kafka client configuration
dictionaries are copied.

### Failure path

The single-row failure handler captures `datetime.now(UTC)` before sending to
the DLQ, passes `_describe(err)`, `_error_kind(err)` and `stage="produce"`. Parent batch errors do
not replace the individual row's error. DLQ calls remain inside the primary
producer's timed delivery phase; they do not receive its stats. The existing
DLQ flush must succeed before primary production returns.

### Queries

The two use cases, against the table above:

```sql
-- kinds of error first seen in the last day, across the system
SELECT node.name, stage, error_kind, min(time) AS first_seen, count()
FROM traffic_event_dlq GROUP BY ALL HAVING first_seen > now() - INTERVAL 1 DAY;

-- one node's errors, by kind
SELECT error_kind, count(), any(error), any(event)
FROM traffic_event_dlq
WHERE node.name = 'el-traffic' AND time > now() - INTERVAL 7 DAY
GROUP BY error_kind;
```

`time` is the failure time, not the DLQ arrival time, so a poll for rows
`time > last_check` can miss a row written just after the check; a
first-seen query per `error_kind`, as above, does not depend on that.

## Implementation Steps

1. Add `tkati_core/dlq.py`: the `Stage` literal, `DlqNode`/`DlqSource`/
   `DlqTarget`/`DlqContext` (with `metadata`), their Arrow struct types,
   `node_identity`, `iso_time` and `dlq_envelope_table`.
2. Make `Producer.produce_dlq` take `error_kind`, `stage` and `context` and
   default to `dlq_envelope_table`; forward `dlq_context` through `build_producer`.
3. Override `produce_dlq` for Kafka JSON (field order, native event JSON,
   nested metadata) and ClickHouse (tuples, event JSON, DateTime); add
   `_error_kind`; capture single-row errors, kinds, failure times and
   `stage="produce"` in the recursive fallback, and forward the context.
   In the Kafka producer, track DLQ delivery reports.
4. Add `NodeIdentitySettings` as `NodeSettings.node`; build `node` and `source`
   in `_NodeBase.from_settings`, and `target` in
   `ClickhouseProducer.from_output_settings`.
5. Update rejection assertions, add codec/context/schema/failure unit tests,
   and exercise both real DLQ backends through the node settings factory.
6. Document the schema and migration in the core and node-el READMEs.

## Compatibility and rollout

This changes the DLQ payload contract. Kafka consumers must read original
columns from `event` instead of the envelope root; any DLQ topic schema or key
column configuration must match the new envelope. Prepare a ClickHouse DLQ
table with the nine columns above before deploying, and point `[dlq.table]`
at it. Existing primary-table-shaped DLQ tables are not compatible. Older DLQ
records are not rewritten. Processing remains at-least-once.

Emitting `parse` and `transform` records later adds rows with new `stage`
values, not columns. A failure before production has no `target`, and a parse
failure's `event` will be the raw payload text rather than a parsed row; that
is decided with the follow-up that routes those failures.

## Implementation notes (as built)

Kafka's native untracked `flush()` waits until messages have either succeeded
or failed, but does not surface their delivery errors. A regression test with
a real producer and a closed localhost port reproduced a silent completion.
Kafka DLQ sends now use internal delivery tags, descending from `sys.maxsize`
to stay separate from the harness's increasing batch tags. `flush` and `close`
check their delivery reports before completion. They remain asynchronous until
that check, so isolating multiple bad rows does not wait per DLQ send. Native
APIs, ordinary output delivery tags, and the node's commit policy are unchanged.

The first version of this change carried route context as a free-form
`metadata` dictionary (`dlq_metadata` on the producers), inferred as an Arrow
struct. Before release it was replaced by the typed fields above, for the
reasons in Approach; `metadata` remains only for context nothing filters on,
as JSON text everywhere but Kafka JSON.

Inserting Arrow structs into named, non-nullable `Tuple` columns, and
`ORDER BY (node.name, time)`, were checked against ClickHouse 26.8.

## Verification

- `TZ=UTC uv run pytest packages/tkati-core packages/tkati-node-el -q`:
  **239 passed**. UTC matches CI and is needed by an existing consumer test
  that calls `timestamp()` on a naive datetime.
- `uv run ruff check packages/tkati-core packages/tkati-node-el`: passed.
- `uv run ty check packages/`: passed.
- Six real round-trip cases cover Kafka JSON, Kafka Arrow IPC, and ClickHouse
  DLQs with both `SyncNode` and `PipelinedNode`, asserting field order,
  `error_kind`, `stage`, automatic `node`/`source`/`target`, empty `metadata`,
  and the ClickHouse schema above, including a `node.name`/`error_kind` filter.
- Four real native delivery-timeout cases cover both Kafka formats and node
  types, asserting `DeliveryError`, source rewind, and no commit.
- Codec checks cover UInt64 boundaries, decimals without re-encoding precision
  loss, nulls, nested values, Unicode, event fields named like envelope fields,
  UTC normalization, and arbitrary JSON metadata (mixed-type arrays, UInt64
  maximum). A schema check asserts the Arrow envelope is identical with and
  without context. Settings cases cover the default and configured
  node name and credential exclusion.

Integration services used local `redpandadata/redpanda:v25.2.1` and
`clickhouse/clickhouse-server` instances.
No native API, dependency, or package version changed.
