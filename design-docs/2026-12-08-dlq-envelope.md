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

The current error classification and delivery guarantees are documented in
`design-docs/2026-09-28-clickhouse-error-classification.md` and
`design-docs/2026-10-28-clickhouse-insert-deduplication.md`.

## Goal

Done when:

- Every rejected row reaches its DLQ with `event`, `error`, `time`, and `metadata`.
- `event` contains the row that was attempted, after any transformation.
- `error` describes that individual row's rejection, including its server code.
- `time` records the failed primary insertion, rather than DLQ arrival time.
- Nodes built from settings include their source and failed target in metadata,
  without copying credentials.
- Kafka and ClickHouse DLQs accept the envelope and failures cannot commit the
  source batch.

Non-goals:

- An Orb integration or a new node API for external service failures.
- Changing the error classifier, retry policy, split tokens, or commit policy.
- Recovering the original Kafka payload before transformations or decoding.
- Automatically migrating external ClickHouse tables.

## Approach

Keep rejection policy in the primary ClickHouse producer. Give every producer
a concrete `produce_dlq` method so the receiving backend owns its representation
of the same logical envelope. Preserve the rejected Arrow row's types instead
of inferring them again from Python values; inference can overflow a large
`UInt64`. Build route metadata from explicit settings fields.

## Design

`Producer.produce_dlq(data, *, error, error_time, metadata)` emits one envelope
per input row. Its default representation nests the original Arrow columns
under `event`, adds the error text, formats the aware failure time as ISO 8601
UTC with milliseconds, and nests the metadata object. Kafka continues to honor
its JSON or Arrow IPC format. JSON event encoding uses the existing native
codec, including its handling of nulls, timestamps, and nested values.

The Kafka JSON override embeds native-encoded events using `orjson.Fragment`,
so neither numeric precision nor arbitrary metadata values depend on Python
or Arrow type inference. Arrow IPC uses the nested Arrow envelope directly.

`ClickhouseProducer.produce_dlq` serializes `event` and `metadata` to JSON text
and sends an explicit UTC `timestamp[s]` for `time`. The receiving table is:

```sql
CREATE TABLE traffic_event_dlq (
    event String,
    error String,
    time DateTime DEFAULT now(),
    metadata String
) ENGINE = MergeTree ORDER BY time;
```

The single-row failure handler captures `datetime.now(UTC)` before sending to
the DLQ and passes `_describe(err)`. Parent batch errors do not replace the
individual row's error. DLQ calls remain inside the primary producer's timed
delivery phase; they do not receive its stats. The existing DLQ flush must
succeed before primary production returns.

`build_producer`, `ClickhouseProducer.from_output_settings`, and its constructor
gain an optional `dlq_metadata` argument, accepted positionally or by name.
The settings factory supplies `source: {type, broker, topic}`. The ClickHouse output factory adds
`target: {type, host, port, database, table}` from the actual primary settings;
the port is an integer. Extra top-level metadata keys are retained, while the
output settings define `target`. Direct construction
without metadata uses `{}`; constructing from output settings alone supplies
the target but has no source context. No connection passwords or Kafka client
configuration dictionaries are copied into metadata.

## Implementation Steps

1. Add the concrete envelope method in `tkati_core/producer.py` and forward
   `dlq_metadata` through `build_producer`.
2. Add ClickHouse-specific envelope encoding, capture single-row errors and
   failure times in the recursive fallback, and forward metadata through it.
   In the Kafka producer, preserve event JSON and track DLQ delivery reports.
3. Supply source metadata from `_NodeBase.from_settings` and target metadata
   from `ClickhouseProducer.from_output_settings`.
4. Update existing rejection assertions, add codec/metadata/failure unit tests,
   and exercise both real DLQ backends through the node settings factory.
5. Document the schema and migration in the core and node-el READMEs.

## Compatibility and rollout

This changes the DLQ payload contract. Kafka consumers must read original
columns from `event` instead of the envelope root; any DLQ topic schema or key
column configuration must match the new envelope. Prepare a ClickHouse DLQ
table with the four columns above before deploying, and point `[dlq.table]` at
it. Existing primary-table-shaped DLQ tables are not compatible. Older DLQ
records are not rewritten. Processing remains at-least-once.

## Implementation notes (as built)

Kafka's native untracked `flush()` waits until messages have either succeeded
or failed, but does not surface their delivery errors. A regression test with
a real producer and a closed localhost port reproduced a silent completion.
Kafka DLQ sends now use internal delivery tags, descending from `sys.maxsize`
to stay separate from the harness's increasing batch tags. `flush` and `close`
check their delivery reports before completion. They remain asynchronous until
that check, so isolating multiple bad rows does not wait per DLQ send. Native
APIs, ordinary output delivery tags, and the node's commit policy are unchanged.

## Verification

- `TZ=UTC .venv/bin/python -m pytest packages/tkati-core packages/tkati-node-el -q`:
  **237 passed**. UTC matches CI and is needed by an existing consumer test
  that calls `timestamp()` on a naive datetime.
- `.venv/bin/python -m ruff check packages/tkati-core packages/tkati-node-el`:
  passed.
- `.venv/bin/python -m ty check packages/`: passed.
- The two new test files pass `ruff format --check`.
- Six real round-trip cases cover Kafka JSON, Kafka Arrow IPC, and ClickHouse
  DLQs with both `SyncNode` and `PipelinedNode`, including automatic route
  metadata and the ClickHouse `DateTime DEFAULT now()` schema.
- Four real native delivery-timeout cases cover both Kafka formats and node
  types, asserting `DeliveryError`, source rewind, and no commit.
- Codec checks cover UInt64 boundaries, decimals without re-encoding precision
  loss, nulls, nested values, Unicode, event fields named like envelope fields,
  UTC normalization, and arbitrary JSON metadata. Additional unit cases cover
  enqueue/flush/ClickHouse failures and credential exclusion.

Integration services used temporary local containers from the existing
`redpandadata/redpanda:v25.2.1` and `clickhouse/clickhouse-server:latest` images.
No native API, dependency, or package version changed.
