---
status: DRAFT
---

# DLQ for parse and process failures

## Context

`design-docs/2026-12-08-dlq-envelope.md` defines the DLQ record as `time,
event, error, error_kind, node, stage, source, target, metadata`. Its `stage`
field (`tkati_core.dlq.Stage`) reserves `parse` and `transform` alongside
`produce`, but only `produce` is ever written: rows ClickHouse rejects as bad
data, isolated by `_insert_with_dlq_fallback` in
`tkati_core/clickhouse/producer.py`. A failure at any earlier step either
blocks the node or loses data.

### Where the DLQ is wired today

The DLQ producer reaches only the output producer.
`_NodeBase.from_settings` in `tkati_core/node.py` passes it to
`build_producer(settings.output, dlq_producer=..., dlq_context=...)`. The
node keeps its own `_dlq` reference only to close it. The consumer and the
node's loop body cannot write to it.
`NodeSettings._dlq_needs_output` in `tkati_core/settings.py` rejects a `[dlq]`
without an `[output]`, on the assumption that the DLQ takes only rows the
output rejects. A node without an output producer therefore cannot have a
DLQ at all.

### Parse failures

`KafkaConsumer` in `tkati_core/kafka/consumer.py` has two read paths, and
they fail in opposite ways:

- **`read_arrow` stalls.** It parses the whole batch in one
  `parse_ndjson` call, pyarrow's JSON reader against the topic schema. One
  malformed message, a value that does not convert to its schema type, or a
  tombstone (`RawBatch.tombstones`) raises for the whole batch. The harness
  rewinds the batch, the node exits, and on restart it reads the same batch
  and fails again. One bad message stops the partition until someone deletes
  or skips it by hand. A comment above `read_arrow` already flags this.
  Both shipped nodes, `tkati-node-el` and `tkati-node-dedup`, read with
  `consume_arrow()`.
- **`read_pylist` loses data.** It parses each message with `orjson` and
  skips one that fails, logging an error. The skipped message's offset is
  committed with the rest of the batch, so it is lost silently: no DLQ record,
  no metric.

Parsing runs on the read-ahead thread when `[pipeline] read_ahead` is above
0, which is the default (1). It does not run on the loop thread, where the
output producer and its DLQ calls run.

`RawBatch` (`tkati_core/_native.pyi`) exposes the payloads and an opaque
`BatchOffsets`. It does not expose each message's partition and offset. A
failed message therefore cannot be traced back to its position in Kafka.

### Process failures

A node's processing step runs in its loop body, between reading a batch and
calling `done()`. The harness rule (`tkati_core/node.py`) is that an exception
there rewinds the batch and propagates. Retrying a failed batch cannot help
when the data causes the failure, so the node crash-loops exactly as it does
on a parse failure.

- **`tkati-node-el`** runs the optional user `transform(batch: pa.Table) ->
  pa.Table` (`design-docs/2026-10-05-node-el-transform.md`). The function sees
  a whole batch, so its exception names no row. Its output need not
  correspond row-for-row to its input, since it may filter, add or reorder
  rows. A transform bug and a single row it can't handle look the same
  from outside.
- **`tkati-node-dedup`** reads the key field and counter columns of every
  batch. A row it can't process fails the batch the same way.

The envelope calls this stage `transform`, after node-el's section. It
covers any node's processing, though, and dedup has no transform.

### Constraints from the envelope

- `event` is a nested object in Kafka JSON and a struct in Arrow. A payload
  that failed to parse is neither. The Kafka JSON path embeds `event` with
  `orjson.Fragment`, so a non-JSON payload would produce an invalid DLQ
  message. It may also not be valid UTF-8.
- `target` describes the output being written. It doesn't apply to a failure
  before production.
- The DLQ must be flushed before the source batch is committed, and a DLQ
  failure must fail the batch. That is the delivery rule the produce stage
  already follows.

## Goal

Done when:

- A message that fails to parse reaches the DLQ with `stage = "parse"`, its
  original payload, and the parse error. The rest of its batch is processed
  and committed normally. This holds for `read_arrow` and `read_pylist` alike.
- A failed parse record identifies where the message came from: its topic,
  partition and offset, so it can be fetched again or skipped deliberately.
- No message is dropped without either a DLQ record or a failed batch. The
  silent skip in `read_pylist` is gone.
- When a node's processing step fails because of particular rows, those rows
  reach the DLQ with `stage = "process"`, the error, and the input row as it
  was before processing. The rest of the batch is processed, delivered and
  committed normally.
- A failure that is not the data's fault still fails and rewinds the batch,
  without filing every row in the DLQ: a processing step that fails for every
  row, or an unavailable dependency such as the dedup store. Parse and
  process need their own equivalent of the produce stage's data-error
  classification.
- The envelope's stage values are `parse`, `process` and `produce`. The
  reserved `transform` value is renamed to `process` before the envelope
  ships, since the stage covers any node's processing.
- A raw payload is represented validly in every DLQ format: Kafka JSON, Kafka
  Arrow IPC and ClickHouse. A reader can tell a raw payload from a parsed
  event.
- Parse and process records are written and flushed before their batch
  commits, and a DLQ failure fails the batch, as for `produce`. Read-ahead
  stays supported.
- A node without an `[output]` can have a `[dlq]` for parse and process
  failures.
- Without a `[dlq]`, parse and process failures fail and rewind the batch, as
  `read_arrow` and the loop body do today.
- A metric counts DLQ records by stage, so a node sending rows to the DLQ is
  visible without querying the DLQ.

Non-goals:

- Changing the produce stage: the ClickHouse error classification, split
  factor, or the `produce` record.
- Consumer-level errors not tied to a message (`RawBatch.errors`, broker
  failures). They stay logged or fatal as today.
- Input formats other than JSON.
- Replaying DLQ records into the input, or tooling to do so.
- Exactly-once DLQ delivery: records stay at-least-once, so a rewound batch
  can file the same failure twice.
- Isolating failures inside user transform code beyond what the transform's
  batch interface allows. For example, transforms that keep state across
  batches.
