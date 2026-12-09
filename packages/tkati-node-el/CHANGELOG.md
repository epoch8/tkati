# Unreleased

* **Breaking:** DLQ records now wrap the attempted row under `event` and include
  the failure time, error and error kind, node (name, consumer group, pod),
  failed stage, source/target, and free-form metadata. Kafka readers must use
  `event.<field>`; ClickHouse DLQs need the nine-column schema in the README. New optional `[node] name` setting. Both Kafka and ClickHouse remain supported DLQ destinations.

# 0.9.0

* New optional `[transform]` section: Python code defining
  `transform(batch: pa.Table) -> pa.Table`, run on every batch between reading
  and writing — for type adaptation, defaults, computed columns, dropping
  columns and filtering rows. Broken code fails at startup; an exception on a
  batch rewinds it. Its time is the `transform` phase on the `perf loop:` line
  and in `/metrics`, and filtered rows count as `dropped`. See the README's
  *Transform*
* Depends on `polars`, so transforms can `import polars` without a custom image

# 0.8.3

* Kafka input and output accept `[input.config]` / `[output.config]`: any
  librdkafka property, passed through to the client. Compression is set this
  way — `"compression.type" = "zstd"`. See "Client configuration" in
  `tkati-core`'s README.

# 0.8.1

* Fix: the perf line's rows in and out are counted for the same batches, so
  "dropped" is no longer skewed (or negative) by batches still in flight at
  report time
* The perf log splits into `perf loop:` (the loop, in the order its phases
  run) and `perf read:` (the read-ahead thread, with a new `wait/loop`), so
  neither line's percentages exceed 100

# 0.8.0

* Runs on `tkati-core`'s `PipelinedNode`: it reads the next batch while
  producing the current one and doesn't wait for each batch's delivery.
  Batches are still committed only once delivered, in read order. About 13x
  the throughput of 0.7.0 against a local broker (most of it from a
  `KafkaProducer.flush()` that no longer costs 100 ms per batch)
* A Kafka delivery failure now stops the node and the batch is re-read,
  instead of being committed with its rows lost

# 0.7.0

* Runs on `tkati-core`'s `Node`. SIGTERM and SIGINT now stop the node after
  the current batch, which is committed, and a second signal forces an exit.
  Before, SIGTERM killed the process without closing anything. Delivery
  guarantees, settings and metrics are unchanged
* `run_one_iteration` is replaced by `run(node)`

# 0.6.0

* Commits exactly the batch it processed (`consumer.commit(batch)`), and on a
  failed produce/flush rewinds that batch before the error stops the node.
  Delivery guarantees are unchanged

# 0.5.2

* **Fixed at-least-once delivery for a Kafka output.** The node committed the
  input offset as soon as the batch was enqueued, so a crash could lose rows
  that had not reached the broker. It now waits for delivery (`flush`) before
  committing. A ClickHouse output is unaffected, since its inserts were already
  synchronous
* The node logs where its wall clock went every 10 seconds, in the same format
  as `tkati-node-dedup`: `consumer/poll`, `consumer/parse`,
  `producer/serialize`, `producer/enqueue`, `producer/deliver` and `commit`.
  The per-batch `Produced N rows` line moved to `DEBUG`. See the README
* **Now listens on port 8000 by default**, serving the perf report's numbers
  as Prometheus metrics at `/metrics`. Disable with `[metrics] enabled = false`
  or `METRICS__ENABLED=false`
* The output producer is closed on shutdown. Before, only the DLQ producer
  was

# 0.3.0

* Initial implementation of `tkati-node-el`: a generic extract/load node that reads
  batches from a configurable input and writes them to a configurable output, picking
  input/output kind from each section's `type` field (`"kafka"` for input;
  `"kafka"`/`"clickhouse"` for output and DLQ)
* At-least-once delivery: input offsets are committed only after a successful write
* Recursive DLQ fallback for the `clickhouse` output kind — a failing batch is split
  and retried down to individual rows, with unwritable rows sent to the DLQ sink
