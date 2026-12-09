# Changelog

One entry per jj change, keyed by its change identifier (stable across
`jj describe`/`jj squash`/rebases — use `jj log -r <change-id>` to look one
up). Newest first.

Each heading ends with the components the change actually touched, so `grep
'^###' CHANGELOG.md` shows what moved and where. A component is a workspace
package, or `repo` for changes to shared, root-level things (docs, CLAUDE.md, CI
beyond a package's own generated workflows). Because every package's
`pyproject.toml` is bumped on every release, a version bump alone does **not**
make a package a component of the change — list only packages whose code, tests,
config or docs changed.

## Unreleased

### Nix dev environment replaces the devcontainer [repo]

- `flake.nix` provides the toolchain (Python 3.13, uv, Rust, just, jj, gh,
  claude-code, clickhouse); `.envrc` loads it with direnv. The root
  `docker-compose.yml` runs Redpanda and ClickHouse with ports published on
  localhost. `.devcontainer/` is gone; README.md describes the setup.
- A `Justfile` wraps the common commands: `sync`, `up`/`down`/`reset`,
  `test`, `lint`, `typecheck`, `rust`, `fix`, `check`, `ci`, `bench`.
- The `test-*.yml` workflows provision their toolchain from the flake's `ci`
  shell instead of setup-uv and the runner's Rust, and start Redpanda and
  ClickHouse from `docker-compose.yml` instead of service containers. The
  Nix store is cached between runs with `nix-community/cache-nix-action`,
  keyed on `flake.nix`/`flake.lock`.

## 0.13.0

### Structured DLQ records for Kafka and ClickHouse [tkati-core, tkati-node-el, repo]

- ClickHouse rows rejected as invalid data now reach the DLQ with the
  attempted row under `event`, plus the failure time, error, error kind,
  node identity, failed stage, source, target and metadata. The optional
  `[node] name` setting defaults to the consumer group.
- **Breaking:** Update Kafka DLQ readers to use `event.<field>` and migrate
  ClickHouse DLQ tables to the nine-column schema in the
  [tkati-core README](packages/tkati-core/README.md) before deploying.
- Kafka DLQ delivery is tracked through `flush` and `close`. A delivery
  timeout fails the batch.
- [DLQ record design](design-docs/2026-12-08-dlq-envelope.md)

## 0.12.0

### Duplicate field counters [tkati-node-dedup, repo]

- Optional `dedup.counter_fields = ["traffic_in", "traffic_out"]` selects
  input columns whose values are summed on rows dropped as duplicates.
  Prometheus exposes a counter for each configured field as
  `tkati_node_dedup_dropped_field_total{field="traffic_in"}`, in the input
  field's units. Include the fields in `input.topic.schema`; the environment
  override is `DEDUP__COUNTER_FIELDS='["traffic_in", "traffic_out"]'`.
- Counters increase only after their batch commits, alongside the existing
  dropped-row counter. Duplicates within a batch, in flight and in the store
  all contribute; batches that fail before commit do not.
- Integer, floating-point and decimal columns are supported. Missing fields,
  unsuitable column types, nulls, negative values, NaN and infinities
  contribute zero. Aggregation uses Arrow kernels in float64; an overflowing
  sum contributes zero. Each configured series starts at zero, and repeated
  field names are counted once. The default empty list adds no field series.
- 22 new broker-free tests cover aggregation, invalid values, commit timing,
  failed delivery and retry, settings, the main entry point and chunked
  columns. Package README and changelog document the settings and PromQL.
  Design doc: `design-docs/2026-10-12-dedup-field-counters.md`.

## 0.11.0

### ClickHouse insert identity across retries [tkati-core, repo]

- Disable automatic HTTP sessions for ClickHouse clients created from output
  settings. A timed-out insert may keep its session locked on the server;
  retries now proceed without `SESSION_IS_LOCKED` (373)
- Generate an `insert_deduplication_token` once per logical produce call and
  reuse it on every attempt. Enable `insert_deduplicate` for synchronous
  inserts. Separate calls get distinct tokens even with identical rows or
  delivery tags. The DLQ fallback keeps the original token when resending the
  full batch and derives distinct tokens for child inserts
- Tokens cover attempts within a produce call, not a new call after a Kafka
  rewind or process restart. ClickHouse deduplication must be enabled and its
  history must retain the token. Delivery remains at-least-once
- Regression tests exercise the real driver with a simulated HTTP transport:
  an insert commits before its response times out, and its retry avoids both
  a duplicate write and a session lock. Additional tests cover DLQ splitting
  and pylist retries. Design:
  `design-docs/2026-10-28-clickhouse-insert-deduplication.md`

## 0.10.0

### Floating-point schema types [tkati-core]

- Kafka JSON input and output schemas now accept `float32`, `float64`, and
  `float` (an alias for `float64`). Both the wire and in-memory Arrow types
  use the declared precision
- Minor version bump: 0.10.0 across the workspace

## 0.9.0

### rlqvvptt — node-el `[transform]`: Python over each Arrow batch [tkati-node-el, repo]

- New optional `[transform]` section in `tkati-node-el`: inline Python defining
  `transform(batch: pa.Table) -> pa.Table`, run on the loop thread on every
  batch before `done()`. Covers type adaptation, defaults, computed columns and
  dropping columns/rows without forking the node. Design:
  `design-docs/2026-10-05-node-el-transform.md`
- The code is executed once at startup as module `tkati_transform`, before the
  node connects to anything; a syntax error, a top-level exception, or no
  callable `transform` stops it there, with tracebacks naming
  `<settings: transform.code>`
- An exception from `transform` fails the batch like any non-data error:
  rewound, not committed, not sent to the DLQ. A non-table return is a
  `TypeError`. The output schema is logged on the first batch and warned on
  whenever it changes
- With a transform configured, the `perf loop:` line and `/metrics` gain a
  `transform` phase (`TRANSFORM_PHASES`); deployments without one log exactly
  as before. Filtered rows count as `dropped`
- `tkati-node-el` now depends on `polars`, the recommended way to write a
  transform. A new ClickHouse roundtrip test pins that Polars' `large_string`
  columns insert into `String`
- Minor version bump: 0.9.0 across the workspace

## 0.8.3

### loopqqlz — Kafka client config passthrough [tkati-core, tkati-node-dedup, tkati-node-el, repo]

- `[input.config]` and `[output.config]` (and `[dlq.config]`) set any librdkafka
  property on the consumer or producer: compression, `linger.ms`, `acks`,
  `client.id`, `SASL_PLAINTEXT`/`PLAIN` auth. Values may be strings, ints or
  bools, and the dict is merged over the properties derived from the typed
  fields. No Rust change was needed — `config_entries` already stringified
  values and lowered bools
- Property names and values are librdkafka's to validate, at client
  construction: `compresion.type` fails node startup with `No such configuration
  property`, `compression.type = "brotli"` with `Invalid value "brotli" for
  configuration property "compression.codec"`. So there is no property list in
  Python to go stale
- The properties tkati sets itself — `PRODUCER_RESERVED`, `CONSUMER_RESERVED`,
  both public — are rejected at settings-parse time rather than merged over.
  `enable.auto.commit` is the one that matters: librdkafka accepts `true`
  silently, and the consumer's explicit-commit protocol depends on it being
  false, so a passthrough that could override it would turn a node's
  rewind-on-failure path into data loss. The other four are reserved only
  because a typed field already sets them
- Compression is set this way rather than through a typed field: librdkafka's
  own error names the bad codec at the same startup a pydantic error would, so a
  `Literal` would have bought one better message at the cost of a second
  mechanism for one property. It pays off far more under `format = "json"`, where
  the codec sees many small near-identical messages, than under `"arrow-batch"`
- `KafkaProducer` and `KafkaConsumer` now agree on
  `kafka_config: dict[str, str | int | bool]`
- No defaults changed: compression stays off and `enable.idempotence` stays
  false unless `config` says otherwise. Audit finding F5's configurability half
  is closed, the reordering half is still open and is the next change
- New `design-docs/2026-10-01-kafka-config-passthrough.md`; F5 marked partly
  fixed in the audit

## 0.8.2

### tzwvropv — ClickHouse insert failures: data errors versus outages [tkati-core, tkati-node-el, repo]

- `ClickhouseProducer` classifies an insert failure by the ClickHouse server
  error code, not by the driver's exception class (`clickhouse_connect` picks
  `DatabaseError` vs `OperationalError` by whether it had retried, so the class
  says nothing). One classifier, `_is_data_error`, drives both the retry policy
  and the split policy
- A parse or value error — the codes in the new public `CH_DATA_ERROR_CODES` —
  is no longer retried: it costs one insert and goes straight into the recursive
  split. Isolating one bad UUID in a 1 000-row batch used to take ~1 100 inserts
  × 2s of sleep, over half an hour
- Any other failure no longer splits to the DLQ. It keeps its 3 retries and is
  then raised, so the batch is rewound rather than quarantined; schema errors
  such as `TYPE_MISMATCH` are deliberately in this group, so a missed migration
  stops the node. Audit finding F3, now closed
- `clickhouse-connect` floor raised to `>=1.4.2` for `Error.code`
- `test_ch_producer.py` grew to 28 tests: ten used a bare `Exception` to reach
  the DLQ, which is the behaviour this removes, so each now names the kind of
  failure it means. `tkati-node-el` gained the one end-to-end test that a real
  ClickHouse rejecting a bad UUID really does carry code 376
- New `design-docs/2026-09-28-clickhouse-error-classification.md`; F3 marked
  fixed in the audit

## 0.8.1

### nvuwnkqr — Perf report: loop and read lines [tkati-core, tkati-node-dedup, tkati-node-el, repo]

- `PhaseStats` split out of `LoopStats`: one thread's phases, `record`,
  `phase`, `reset` and a one-line `report` labelled by `label=`. `LoopStats`
  subclasses it with the counters, the `perf over` header and `totals()`.
  Consumer and producer signatures take `PhaseStats`.
- The node harness keeps `node.stats` (`LoopStats(label="loop")`) and
  `node.read_stats` (`PhaseStats(label="read")`: `CONSUMER_PHASES`, plus the
  new `wait/loop`, timed in `_hand_over`, with read-ahead), and reports the
  second whenever the first reports. Only the loop's stats are exported to
  Prometheus. Without read-ahead the synchronous read is timed as
  `wait/input`. The phase constants lose `CONSUMER_PHASES` and are in
  chronological order, and `phases=` containing them raises.
- node-dedup's `_PHASES` drops `CONSUMER_PHASES` and puts `write` after
  `commit`, where it runs.
- READMEs of tkati-core, node-dedup and node-el describe the two lines.
- Design doc `design-docs/2026-09-27-perf-report-lines.md`.

### ltuworuq — Count rows in at commit [tkati-core, repo]

- `rows_in` moved from `_NodeBase._next_event` (read) to `_NodeBase._commit`,
  next to `rows_out`. Under `PipelinedNode` a stats report could land between
  a batch's read and its commit, so an interval counted a batch's input and
  another its output, and node-dedup's perf line showed negative drops.
  Rewound batches no longer count toward `rows_in`.
- Tests: rows in/out counted together at commit under `PipelinedNode`, and
  not at all for a rewound batch.
- Design doc note in `design-docs/2026-09-26-pipelined-worker-loop.md`.

## 0.8.0

### onvqqtpt — PipelinedNode [tkati-core, tkati-node-el, tkati-node-dedup, repo]

- New `PipelinedNode`, a sibling of `SyncNode` (not a subclass). Its `done()`
  sends the output and returns without waiting for delivery; batches are
  committed later, in read order, once delivered. Work that must follow the
  commit goes in `done(..., after_commit=fn)`. `[pipeline] max_in_flight`
  (default 4) caps how many finished batches may wait, and `done()` blocks
  past it (`wait/in-flight`). A clean exit or stop drains and commits them.
- node-el and node-dedup run on `PipelinedNode`. node-dedup checks new batches
  against the keys sent in uncommitted batches as well as the store, so
  cross-batch dedup stays exact, and marks keys seen in `after_commit`.
- `tkati_core.testing`: `memory_pipelined_node`, and `MemoryProducer`
  `deliver="manual"` with `release`/`fail`/`on_wait`.
- `benchmarks/bench_node_pipeline.py`: node-el's loop, Kafka to Kafka, 200k
  rows in batches of 1000 against local Redpanda: `SyncNode` ~90k rows/s,
  with read-ahead ~97k, `PipelinedNode` ~128k.
- Design doc: `design-docs/2026-09-26-pipelined-worker-loop.md` (Phase C).

### skswwwqq — Read-ahead [tkati-core, tkati-node-el, tkati-node-dedup, repo]

- Nodes built with `from_settings` read the next batch on a background thread
  while the loop body processes the current one. `[pipeline] read_ahead`
  (default 1; 0 turns it off) sets how many batches may wait. `done()` is
  unchanged, and batches read ahead but not handed out are never committed.
- New phase `wait/input`: time the loop waited for the reader. It is a
  required column, so custom `phases=` tuples add it (node-dedup's does).
- The native consumer takes a read lock for polling, committing and seeking,
  so a commit no longer waits for a poll on another thread. `close()` stops a
  concurrent poll within one 100 ms step instead of waiting out its batch
  timeout. `LoopStats.record` takes the stats lock, since the reader records
  phases too.
- Design doc: `design-docs/2026-09-26-pipelined-worker-loop.md` (Phase B).

### klmnkqvx — Per-message Kafka delivery reports [tkati-core, repo]

- The native producer records every delivery report against the tag its
  message was sent with. `Producer.produce_arrow` / `produce_pylist` take
  `tag=`, and the new `Producer.wait_delivered(tag, timeout)` raises
  `DeliveryError` if any of that tag's messages failed.
- `SyncNode.done()` tags each batch's output and checks it after the flush.
  Before, a message the broker rejected or librdkafka gave up on still let
  `flush()` return, and the batch was committed: those rows were lost.
- `KafkaProducer.flush()` waits on those delivery reports instead of calling
  librdkafka's flush. That one returned only after its full 100 ms step,
  because the producer's background thread had already served the reports,
  so every flush (one per batch in both nodes, since 0.5.0) cost at least
  100 ms. It now takes as long as the deliveries do: about 6 ms for a
  1000-row batch against a local broker.
- Design doc: `design-docs/2026-09-26-pipelined-worker-loop.md` (Phase A).

### pkzwpzlm — Rename Node to SyncNode [tkati-core, tkati-node-el, tkati-node-dedup, repo]

- `tkati_core.Node` is renamed to `SyncNode`, with no alias, ahead of a
  sibling `PipelinedNode`. The shared parts move to a private `_NodeBase`.
  Migration notes: `MIGRATION.md`.

## 0.7.0

### nxsrlkrt — Worker loop harness [tkati-core, tkati-node-el, tkati-node-dedup, repo]

- `tkati-core` gains `Node`, a harness that runs a node's loop. Node code is
  `for event in node.consume_arrow():` (or `consume_pylist()`) over `Batch`
  and `Idle` events. The harness owns the
  input, output, DLQ, `LoopStats`, the metrics server and shutdown. The node
  finishes each batch with `node.done(event, output_arrow=table)` (or
  `output_pylist=rows`), which sends the
  output, waits for delivery and commits the batch. Asking for the next event
  without it raises. An exception before it rewinds the batch.
- `Node` also supports nodes without an output producer (`NodeSettings.output`
  is optional), which deliver their output themselves and report it with
  `node.done(event, rows_out=n)`.
- SIGTERM and SIGINT now stop both nodes after the current batch, which is
  committed, and close everything. Before, SIGTERM killed the process without
  running any cleanup, so node-dedup's store lost keys it hadn't flushed.
- Both nodes' hand-written loops are replaced by `run(node, ...)` functions on
  `Node`. Loop tests move to `tkati-core` and run against the new in-memory
  doubles in `tkati_core.testing`.
- Design doc: `design-docs/2026-09-26-worker-loop-harness.md`.

## 0.6.0

### tptxzquv — Explicit per-batch commit and rewind [tkati-core, tkati-node-el, tkati-node-dedup, repo]

- **Breaking (tkati-core):** `Consumer.read_arrow` / `read_pylist` return a
  `ConsumedBatch` (`.data` is the table or list). `commit()` becomes
  `commit(batch)`, which commits exactly that batch's offsets instead of
  everything polled so far. The new `rewind(batch)` seeks back so a failed
  batch is read again. Both must be called in read order, or they raise
  `ValueError`. This is groundwork for pipelining, where several batches are in
  flight at once.
- The native consumer records each batch's first and last offset per partition
  while polling (`BatchOffsets`, opaque to Python). It commits them with an
  explicit `TopicPartitionList` and rewinds with `seek_partitions`.
- Both nodes commit the batch they read, and rewind it when processing fails
  before re-raising. `tkati-node-dedup` counts `rows_out` only after a batch
  succeeds.
- Migration notes: `MIGRATION.md`. Design doc:
  `design-docs/2026-09-26-explicit-batch-commit.md`.

## 0.5.2

### ovpxopzr — node-el loop stats, metrics and flush-before-commit [tkati-node-el, tkati-node-dedup, repo]

- `tkati-node-el` flushes the producer before committing the input offset.
  Before, a Kafka output only enqueued the batch before the commit, so a crash
  could lose rows despite the documented at-least-once guarantee.
- `tkati-node-el` times its loop with `LoopStats`, as `tkati-node-dedup` does.
  It passes `stats` to the consumer and producer, times `commit` itself, logs
  the perf report every 10s and serves it on `:8000/metrics` through a new
  `[metrics]` settings section. The per-batch log line moved to `DEBUG`.
- Both nodes close their output producer on shutdown, before the DLQ
  producer. Before, only the DLQ producer was closed.
- Design doc: `design-docs/2026-09-26-node-el-loop-stats.md`.

## 0.5.1

### nqzmolxt — Drop the node label and LoopStats.name [tkati-core, tkati-node-dedup]

- `LoopStatsCollector` exports its counters without a `node` label. The scrape
  target's `job`/`instance` already identifies the node. PromQL in the README
  and in `metrics.py` uses `sum without (phase)` instead of `sum by (node)`.
- `LoopStats.name` is removed. Its only other use was the prefix on the perf log
  lines, which now start with `perf`. All callers and README examples are
  updated.

## 0.5.0

### qxsutmsp — Explicit dropped-rows metric for the dedup node [tkati-node-dedup]

- New Prometheus counter `tkati_node_dedup_dropped_rows_total`: the rows the
  dedup node drops as duplicates, i.e. the perf log line's `dropped`. Before
  this it was only derivable in PromQL as
  `tkati_rows_in_total - tkati_rows_out_total`.
- It is a plain `prometheus_client.Counter` on the default registry, which
  `start_metrics_server` already serves, so tkati-core is unchanged.
- It is incremented only after the batch's offsets are committed. A batch that
  fails before that point is re-read after restart, so counting it earlier
  would count its drops twice. Tests cover both cases.

### rmmvtyxs — Native Kafka consumer and producer [tkati-core, repo]

- The nodes were bottlenecked on JSON:
  - Producing Arrow as JSON built a Python dict per row (`to_pylist()`) and
    then ran orjson on each one: 7.4 s per 1M rows.
  - Consuming parsed a Python-assembled `BytesIO` as a single block, so on
    one core.
- `tkati_core._native` is a pyo3 extension. It owns the Kafka client (rdkafka,
  with librdkafka and zstd statically linked, built without TLS for now) and does the heavy work
  with the GIL released. `KafkaConsumer`/`KafkaProducer` keep their Python
  interface as thin wrappers.
- Encoding: arrow-json per column, rayon over row ranges, one payload per row.
  It is 29–44x faster (0.24 s per 1M rows), and its output is byte-identical to
  the old path except for float formatting. Timestamps get a custom encoder so
  that their ISO strings keep `datetime.isoformat()`'s shape.
- Decoding stays on pyarrow's C++ reader, which benchmarked faster per core
  than arrow-json. What changed is its input: one contiguous NDJSON buffer,
  assembled natively while polling and exported zero-copy through the buffer
  protocol, with block sizes chosen so that every core gets a share. It is
  1.7–2.8x faster, with unchanged parsing semantics.
- `read_pylist`/`produce_pylist` stay on orjson, because building Python
  objects is GIL-bound.
- Broker-free parity tests (`tests/test_native_codec.py`) pin the old and new
  paths against each other. `benchmarks/bench_kafka_json.py` measures them.
- Packaging: tkati-core builds with maturin, as abi3 wheels for manylinux
  x86_64 and aarch64. The `test`/`publish` workflow templates gained a maturin
  variant: Rust caching, fmt/clippy/test, and a `maturin-action` wheel
  matrix. Dependent packages' test workflows cache tkati-core's Rust build.
  The variant lives inside the existing templates, not new template types, so
  that `publish-tkati-core.yml` keeps the filename PyPI trusted publishing is
  pinned to.
- The devcontainer gets `build-essential` and `perl` for the vendored C
  builds. CLAUDE.md covers the Rust workflow and adds `Cargo.toml` to the
  version bump checklist.

## 0.4.5

### nltnrvuo — Export LoopStats as Prometheus metrics [tkati-core, tkati-node-dedup]

- The perf breakdown was only a log line every 10s, which can't be graphed or
  alerted on. `tkati_core.metrics.LoopStatsCollector` exposes the same numbers
  as Prometheus counters:
  - `tkati_phase_seconds_total{node,phase}`
  - `tkati_wall_seconds_total{node}`
  - `tkati_rows_in_total` and `tkati_rows_out_total`
  - `tkati_iterations_total` and `tkati_starved_iterations_total`

  `start_metrics_server(MetricsSettings, stats)` serves them from a daemon
  thread.
- Everything is a monotonic counter, and rates and shares are left to PromQL.
  `tkati_wall_seconds_total` is the 100% denominator, so a phase's share is
  `rate(phase) / ignoring(phase) group_left rate(wall)`, which is exactly the
  log line's percentage. It is a separate metric rather than a `phase="total"`
  series, because a total inside the phase metric would be counted twice by
  `sum by (node)`.
- `LoopStats` keeps running totals that `reset()` folds each interval into, and
  `totals()` reads them at scrape time. A lock covers only the fold and the
  read, so a scrape can never catch a counter going backwards. The hot path
  (`record()`, `+=`) takes no lock and pays nothing for being exported.
- **`tkati-node-dedup` now listens on port 8000 by default.** This is visible
  to deployments. Opt out with `[metrics] enabled = false` or
  `METRICS__ENABLED=false`.
- New `tkati-core` dependency: `prometheus-client`.

### rzvtzzns — Promote read_pylist to the base Consumer [tkati-core]

- `read_pylist` was defined only on `KafkaConsumer`, so a caller holding the
  `Consumer` that `build_consumer` returns had to cast to call it. An app
  outside this repo calls it. It is now an abstract method on `Consumer`, next
  to `read_arrow`, with the same `stats` attribution. This matches `Producer`,
  which has always declared `produce_pylist`.
- The base docstring states how it differs from `read_arrow`: a message that
  fails to decode is skipped and logged instead of failing the batch.
- **Breaking** for any `Consumer` subclass outside this repo, which must now
  implement `read_pylist`. `KafkaConsumer`, the only implementation here, is
  unchanged.

### lkpyyqzq — Split the producer's time into serialize, enqueue and deliver; prefix core phases [tkati-core, tkati-node-dedup]

- Follows 0.4.4's consumer split. The dedup node's `produce` phase (~39%) was
  still one number covering three things with unrelated fixes: encoding rows
  (Python CPU), one `produce()` call per message into librdkafka (message
  count), and the blocking `flush` (broker acks). `Producer.produce_arrow`,
  `produce_pylist` and `flush` now take an optional `stats: LoopStats` and
  record **`producer/serialize`**, **`producer/enqueue`** and
  **`producer/deliver`**. `tkati_core.PRODUCER_PHASES` names them, for nodes to
  splice in.
- `KafkaProducer` used to encode each row and enqueue it in the same loop.
  It now encodes the whole batch first and then enqueues it, so the two can be
  timed separately. The messages produced are unchanged.
- `ClickhouseProducer` records its whole insert as `producer/deliver`, because
  `clickhouse_connect` encodes and sends in a single call. Its DLQ producer is
  not handed `stats`: the fallback already runs inside that block.
- `KafkaConsumer.read_pylist` now takes `stats` too, split like `read_arrow`.
- **Report format change:** every phase timed inside core is now prefixed with
  its component. `poll`/`parse` from 0.4.4 are renamed
  `consumer/poll`/`consumer/parse`, and `produce` is replaced (not wrapped) by
  the three `producer/` phases. Node-owned phases (`lookup`, `write`, `commit`)
  stay unprefixed. Anything that searches logs for `poll=` or `produce=` needs
  updating.

## 0.4.4

### wqmmyrsz — Split the consumer's read time into poll and parse [tkati-core, tkati-node-dedup]

- The dedup node's perf report showed `read` as its largest phase (~49%), but
  that single number covered both waiting on the Kafka broker and JSON-parsing
  the batch into Arrow — two things with unrelated fixes. `Consumer.read_arrow`
  now takes an optional `stats: LoopStats` and attributes its own time to
  **`poll`** and **`parse`** separately, so the next optimization has something
  to aim at.
- `tkati_core.CONSUMER_PHASES` is the ordered pair of names, exported so nodes
  splice it into their phase tuple instead of restating it — a rename in core
  would otherwise leave a node's column silently reading `0.00s`.
- `read` is **replaced** by `poll`/`parse` in `tkati-node-dedup`'s report, not
  nested inside them. An umbrella phase would double-count that time and break
  the property that phase percentages fall short of 100%, with the shortfall
  being genuinely unaccounted work.
- Note when reading `poll`: it is not pure broker wait. Handing each message
  from librdkafka to Python costs ~0.8 us even against a fully pre-buffered
  topic, so a batch of 2000 carries ~1.6ms of floor. Measured live, that was
  about a tenth of `poll`.
- The consumer's per-batch `logger.info` lines are now `logger.debug`. At
  production throughput they were tens of lines a second, which buried the
  perf report; the cost itself was only ~0.1% of wall clock. Row-count
  mismatches and parse failures still log at `warning`/`error`. **This changes
  `tkati-node-el`'s log output too**, which is otherwise untouched.

## 0.4.3

### rsmnyupm — Speed up the dedup store's RocksDB path [tkati-core, tkati-node-dedup]

- `BucketedDedupStore` ran entirely on RocksDB's defaults: **no bloom filter at
  all** (`filter_policy` is nullptr unless you configure one), an 8MB block
  cache, no memtable bloom, and Snappy compression. Since duplicates are rare in
  practice, nearly every lookup is a miss — the exact case a bloom filter exists
  to make free. Measured on a 5M-key bucket at a 2% hit rate, all in
  `benchmarks/bench_store.py`: **4.32 → 0.80 µs/key, a 5.4x speedup**, with
  data-block reads down ~40x. Writes cost ~10% more (1.63 → 1.80 µs/key).
- **`BlockBasedOptions.set_bloom_filter()` is broken in rocksdict 0.3.29** (the
  current release) and the store deliberately does not use it. It writes the
  filter into the SSTs — the on-disk size grows by exactly bits x keys — but the
  read path never consults it: `rocksdb.bloom.filter.useful` stays at 0 and the
  data-block read count is identical with the filter on and off. Verified for
  `raw_mode` on and off, block-based and full filters, format versions 5 and 6,
  and `get`/batched multi-get/`key_may_exist` alike. The working path is
  `Options.optimize_for_point_lookup()`, which reaches RocksDB's own helper;
  note that calling `set_block_based_table_factory()` afterwards silently undoes
  it. The helper fixes bits-per-key at 10, so there is no knob for it.
- Memtable whole-key bloom at ratio 0.02. Only measurable against a *warm*
  memtable (3.23 → 0.85 µs/key); higher ratios are worse, not better, because a
  larger bloom probes with worse cache locality.
- Compression defaults to `none`: Snappy measured 2x slower on reads (2.84 vs
  1.37 µs/key) to save ~30% disk on keys that are high-entropy and barely
  compress, in a store that is deleted within the hour.
- WAL disabled for dedup writes, worth ~5% on the write path. The dedup store is
  now explicitly not crash-durable: a hard kill loses up to one write buffer of
  state, which forwards some duplicates but can never drop an event. Kafka's
  committed offset, not RocksDB, is the durability boundary. README updated;
  `disable_wal = false` restores the old behavior.
- Two changes that look obviously right for this workload measured **worse** and
  are documented in `RocksDBSettings` so they don't get "fixed": a 256MB write
  buffer (25% worse writes, 20% worse reads than 64MB), and disabling
  auto-compaction (bought nothing on writes, since compaction runs on background
  threads, while costing 2.2x on reads as L0 files accumulated).
- New `[dedup.rocksdb]` settings block, all of it performance-only —
  `test_tuning_variants_do_not_change_semantics` parametrizes the store across
  every knob and asserts the answers never change.
- The node now logs where its wall clock went every 10 seconds — `read`,
  `lookup`, `produce`, `write` and `commit` as seconds and percent of the
  interval — plus a `starved` count for iterations that were waiting on the
  broker rather than CPU-bound. Percentages are of the interval rather than of
  each other, so they don't sum to 100 and unaccounted time stays visible. The
  former per-batch `INFO` line is now `DEBUG`; its counts are in the interval
  line. The store itself carries no instrumentation: `bench_store.py` brackets
  the calls it wants to time, so nothing measures the production hot path.
- That instrumentation lives in `tkati-core` as `LoopStats`, not in this node:
  every node's loop has the same shape, and `tkati-node-el`'s differs only in
  having no lookup or write phase. Phase names, log prefix and cadence are
  constructor arguments; the dedup node supplies its own five phases. As a
  consequence of generalizing, the in/out delta is now labelled `dropped`
  rather than `deduped`, since not every node that filters is deduplicating.
- Fixed: a bucket that failed to open at startup was never in `_dbs`, so
  `cleanup_expired` could not reach it and it sat on disk until the next
  restart. It now sweeps the filesystem too.
- `encode_keys` casts to `pa.binary()` instead of `.encode()`-ing each row (~25%
  off that step). The cast stays two-step because pyarrow has no direct
  int64->binary cast and the dedup field is routinely an integer column.

## 0.4.2

### rwoxuqpw — Make the dashboard follow the light/dark color scheme [tkati-dashboard]

- Every color in `packages/tkati-dashboard/src/tkati_dashboard/static/index.html` is now a CSS
  custom property defined once in the `<style>` block as a `light-dark(<light>, <dark>)` pair,
  with `color-scheme: light dark` on `:root` (plus the matching `<meta>`). Light values are the
  previous hardcoded hexes, so light mode is unchanged. Inline styles in the React code reference
  the tokens as `"var(--…)"` strings — including `GROUP_COLORS`/`FALLBACK_COLORS` and
  `SELECTED_EDGE_COLOR` — so a scheme change repaints in CSS alone: no `matchMedia` listener, no
  re-render, and `layout()`'s memoized dagre run isn't touched.
- React Flow v11 has no dark mode of its own (`colorMode` is v12+), so its stylesheet's
  hardcoded colors (edge paths, handles, controls, minimap, attribution) are overridden in the
  same `<style>`, which loads after the esm.sh `<link>`. The minimap node fill, minimap mask, and
  background dots are SVG presentation attributes in v11, so they're themed with CSS rules rather
  than props: `MiniMap` switched from `nodeColor` to `nodeClassName` (`minimap-node--<group>`,
  with `group` added to each node's `data`).
- Arrowheads: `<ReactFlow defaultMarkerColor="var(--edge)">` for plain edges. v11 applies marker
  colors through the polyline's inline `style`, where `var()` resolves. The highlighted edge's
  marker uses `SELECTED_EDGE_COLOR` (`var(--accent)`) the same way.
- `light-dark()` requires Chrome 123, Firefox 120, or Safari 17.5 (all 2024).

## 0.4.1

### ulyqzzps — Break consumer lag down per partition in the dashboard inspector [tkati-dashboard]

- The inspector panel's "Consumer lag" section (`ConsumerLagSection` in
  `packages/tkati-dashboard/src/tkati_dashboard/static/index.html`) renders each consuming
  edge as its own block: the existing summary row (`← other-node (group_id)`, the group's total
  lag, a per-row "↻") followed by a new `PartitionLagTable` listing `partition`/`lag` for every
  partition, sorted by partition id. An aggregate alone can't tell a backlog spread evenly over
  a topic's partitions from one stuck partition holding all of it.
- No backend change: `lag.fetch_consumer_lag` has always returned `partitions[]` (with
  `partition`, `committed_offset`, `high_watermark`, `lag`) next to `total_lag`, and
  `GET /api/flows/{flow_id}/nodes/{id}/consumer-lag` has always passed it through — the frontend's
  `fetchLag` was dropping everything but `total_lag`, and now keeps the array in `lagByEdge`.
  So the breakdown costs no extra broker round trips and rides the existing refresh paths
  (initial load, auto-refresh interval, per-row and global "↻") unchanged.
- The table renders only for a resolved lag, so a loading or errored edge — or a topic with no
  partitions — shows just its summary row as before. It scrolls within a `maxHeight: 160`
  container, matching `TopicStats`, so a high-partition-count topic doesn't push the panel's
  later sections off screen.
- The graph's own labels (`edgeLabel`) stay aggregate-only deliberately: their line count feeds
  the canvas text measurement that sizes nodes for dagre, so per-partition lines there would
  relayout the graph on every refresh tick.

## 0.4.0

### mtxpxzkt — Add tkati-dashboard: multi-flow dataflow graph viewer [tkati-dashboard, repo]

- New package `tkati-dashboard`: a FastAPI server (`app.py`) plus a single-file React
  18/ReactFlow v11 frontend (`static/index.html`, no build step, ESM imports from esm.sh) that
  reads one or more serialized tkati dataflow directories (`dataflow.py`'s `load_dataflow`, per
  [docs/dataflow-serialization.md](docs/dataflow-serialization.md): a directory of
  `*.json`/`*.yaml`/`*.yml` fragments, freely mixable, no manifest, merged via a `"nodes"` dict or
  a singular top-level `"node"` object) and renders each as a graph laid out left-to-right by
  `dagre`, sized from each node's real measured label box rather than a flat grid.
  `load_dataflow` enforces unique-or-identical node ids across fragments, edges referencing
  existing nodes, and (optional) `schema` field types against `tkati_core.type_mapping`; a
  dataflow's name is its directory's own name.
- Multi-flow (`flows.py`, `main.py`, `app.py`): the CLI takes one or more `dataflow_dir`
  positional args and/or a repeatable `--flows-root DIR` (auto-discovering every
  fragment-containing subdirectory as its own flow, rescanned per request). Every route is
  nested under `/api/flows/{flow_id}/...`, plus `GET /api/flows` listing them. The frontend's
  `FlowMenu` (a collapsed ☰ button, shown only with more than one flow) switches between them,
  persisted and reflected in the URL as `?flow=<id>` for bookmarking/sharing.
- Node inspector (`InspectorPanel`/`NodeDetails`): an always-visible, resizable side panel with
  independently collapsible `Connection`/`Config`/`Schema` sections — `Config` renders each entry
  as a card (key as header, pretty-printed value as a code block) via `ConfigCards`. A
  `kafka-topic` node additionally fetches, live and on demand, its most recent messages
  (`GET .../nodes/{id}/snapshot`, `snapshot.py`, a throwaway non-committing consumer group) and
  topic stats — partitioning/replication/config (`GET .../topic-stats`, `topic_stats.py`,
  flagging under-replication and any value differing from the broker default). Both degrade to an
  inline error instead of breaking the page if the broker is unreachable.
- Consumer lag (`lag.py`, `GET .../consumer-lag`, reading committed offsets via
  `Consumer.committed()`, never subscribing/polling as that group): an incoming edge naming a
  `consumer.group_id` renders as its own row stacked inside the *consuming* node
  (`StackedNode`/`layout()`, colored a deeper shade of the node's own color), with its arrow
  landing directly on that row via a named `Handle`; an edge with nothing extra to show stays a
  plain `kind`-only line. Lag is kept fresh via a Grafana-style `RefreshControl` in the graph's
  top-right corner (a manual "↻" plus an auto-refresh interval — Off/5s/15s/30s/1m/5m, persisted,
  paused while the tab is hidden, all backed by one shared `fetchLag` callback) and a per-row "↻"
  in the inspector's "Consumer lag" section.
- Selecting a node glows it blue and highlights every edge touching it the same color
  (`SELECTED_EDGE_COLOR`), drawn above any edge it crosses.
- `examples/simple-pipeline` (two Kafka topics either side of a dedup node, with a
  `seed_kafka.py` script seeding sample events including intentional duplicates) and a bigger
  `examples/analytics-pipeline` exercising fragment merging across four files.

## 0.3.1

### xwxxmoms — Preserve timestamp[ms] through Kafka JSON round trip [tkati-core, tkati-node-dedup, tkati-node-el]

- Fixed `KafkaProducer`'s JSON format silently turning `timestamp[ms]`
  columns into ISO-8601 strings instead of the original epoch-ms int,
  breaking noop consumer→producer round trips (e.g. `tkati-node-el`).
- `KafkaProducer` now accepts an optional output schema (the topic's
  existing `schema` setting) and casts declared columns back to their wire
  type before serializing, symmetric with how `KafkaConsumer` parses them
  in. An unrecognized schema type now raises instead of silently
  defaulting to string.
- Extracted the type-string → pyarrow-type mapping into a shared
  `tkati_core.type_mapping` module used by both the consumer and producer.
- `tkati-node-dedup`'s output topic now declares a `schema` (`settings.test.toml`
  and its test fixtures) so it also benefits from the fix — its `time` field
  round-trips as the original epoch-ms int again.

## 0.3.0

Upgrading from v0.2.0? See [MIGRATION.md](MIGRATION.md) for the full guide
(settings restructuring, renamed parameters, and the two new node packages).

### twqstomm — Add tkati-node-dedup: Kafka-to-Kafka streaming dedup node [tkati-node-dedup]

- New package `tkati-node-dedup`: reads a Kafka topic and republishes it
  deduplicated by a configurable field over a rolling processing-time window
  (e.g. dedup by uid on a 3 hour window).
- Dedup state lives in an embedded RocksDB store partitioned into hourly
  buckets that are auto-cleaned once they age out of the window.
- At-least-once delivery: a key is only marked seen after a confirmed,
  flushed produce, and the input offset is only committed after that — on
  any crash or dedup-store failure the node prefers forwarding a possible
  duplicate over dropping a real event.
- Store lookups and writes are batched against RocksDB (list-based `get()`,
  `WriteBatch`) rather than one call per row, with `pyarrow.compute` used
  for vectorized key encoding, to keep per-batch overhead flat at high
  message volumes.
