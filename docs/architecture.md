# Architecture

`jkq` is a threaded Kafka JSON-processing pipeline around directly assigned
librdkafka consumers. The design keeps Kafka ownership, record actions,
ordering, and shutdown visible while isolating expression runtime values
inside an evaluator pool sized by `--threads` (default `auto`).

```text
CLI and Kafka properties
→ startup expression and output plans
→ partition discovery, direct assignment, and offset resolution
→ one or more Kafka pollers with disjoint partition or bounded range assignments
→ bounded record batches through a shared evaluator pool
→ batched completions and per-partition ordering
→ one output writer
```

Plans that neither evaluate expressions nor explicitly validate JSON bypass the
worker pool. The poller sends pass-through and tombstone completions directly
to the writer.

Evaluator concurrency is internal, derived from Rust's available parallelism
and the actual poller count; see [parallelism and memory](usage.md#parallelism-and-memory).
Ordered records from one partition can be evaluated concurrently. Batching
amortizes transport and credit updates; it does not bind a partition to one
evaluator.

## Boundaries

```text
src/main.rs                process exit behavior
src/cli.rs                 parsing, validation, config, startup plans
src/app.rs                 process IO, signals, pipeline assembly
src/kafka.rs               assignment, offsets, owned records
src/kafka/fetch.rs         native fetch queue, batch extraction, message lifetime
src/transform/mod.rs       shared compiled expressions and variable validation
src/transform/jsonata.rs   jx evaluation, serialization, and record actions
src/runtime.rs             poller, workers, writer, shutdown, statistics
src/runtime/state.rs       admission and completion-frontier state
src/output.rs              compiled formats and JSON envelopes
tests/process.rs           Unix process and signal behavior
```

The transform modules use jx's public compilation, shared-input preparation,
workspace reuse, immutable binding, binding-demand inspection, and compact
serialization APIs. JSON envelope strings and decimal integers are encoded with
native safe Rust formatters in `src/output.rs`.

## Startup

Before polling, `jkq`:

1. parses and validates the CLI and librdkafka properties;
2. reads `@path` values from files, compiles every expression, and
   validates the strict JSON `$vars` object;
3. stores immutable compiled `jx::Expression` values with shared compile-time
   `$vars` bindings in the transform plan;
4. compiles the optional payload format and final output format, combining
   their metadata requirements;
5. creates a consumer and discovers all topic partitions when none were
   selected;
6. fetches watermarks only for ranges that need them, resolves partition
   starts and ends, and captures snapshot highs in that same watermark pass;
7. distributes partitions across the requested number of consumers and
   assigns each partition directly to exactly one, unless explicit unordered
   range sharding divides its bounded interval across independent consumers;
8. installs the bounded pipeline.

With `--range-sharding`, startup resolves explicit `PartitionRange` values:
a source partition, a start offset, and an exclusive end offset. Sharding is
permitted only with `--unordered` and a fixed end. Startup watermarks reject
unavailable starts and ends beyond the retained log. If the consumer count
exceeds partition count, extra consumers are divided evenly across partitions;
each interval is split numerically into contiguous, non-overlapping ranges.
Each range has one owner, and one consumer never owns two ranges of the same
partition. Small spans and admission allowances cap the number of shards.
Without this option, assignment and partition ordering are unchanged.

No shared sequence or output frontier is needed between shards because output
is explicitly unordered. Source offsets and partition identities remain
unchanged. A record at or above its exclusive end finishes that range; EOF
uses the existing watermark check. Sparse offsets need no special handling:
each visible record falls into exactly one half-open range. A compacted tail
with no visible records completes at EOF. Snapshots capture their ends once
before creating any shard clients; later appends cannot extend them. Concurrent
retention/compaction can still remove records, as in an unsharded scan.

A startup failure cannot produce partial record output. `--check` exits after
local plan validation and does not create a consumer.

The Kafka adapter calls `assign`, never `subscribe`. Automatic commits and
offset storage are disabled. Each consumer is owned by one poller thread.
Partitions are paused only after reaching a permanent end or count boundary.
Automatic partition discovery is a startup snapshot; partitions added later
are not assigned to the running process.

## Record Ownership

Each consumer forwards its assigned partition fetch queues into one dedicated
native queue before its initial assignment starts fetching. A fixed 32-slot
reader extracts ready messages with `rd_kafka_consume_batch_queue`; it never
consumes rust-rdkafka's combined event queue. Between refills,
`BaseConsumer::poll(0)` services consumer errors and callbacks, including
statistics. An empty fetch queue waits for one message for at most 100 ms,
so a partial batch does not wait to fill. Assignment is fixed for the run;
a new assignment requires a new reader and fresh forwarding.

The poller copies the payload and only the source metadata required by either
compiled format, then destroys the native message. It never mutates
librdkafka-owned memory or sends native messages to evaluators. The reader
owns its consumer and destroys pending messages and queue references before
the client. Permanent range/count completion still pauses the partition;
already extracted messages outside a completed range are discarded.

Each admitted input gets a dense local partition sequence. Kafka offsets remain
source metadata; the local sequence drives completion ordering even when
offsets are sparse.

Each poller groups admitted inputs into batches capped by record count and
retained source bytes. Partial batches flush when the ready Kafka queue is empty, backpressure
starts, or consumption stops. A poller with buffered work never waits for a
future Kafka record before dispatching that work. All pollers feed the same bounded worker and
completion channels. Workers process each received batch
sequentially, and completions and source-byte releases cross their channels in
batches. Admission, actions, ordering, and byte accounting remain per record.
The completion source metadata retains the original payload length without
retaining another payload copy.

An action is separate from its output representation:

```text
Drop
Tombstone
PassThrough(exact source bytes | compact JSON bytes plus source length)
Project(compact JSON bytes)
```

Every admitted record produces one completion, including drops and fatal
transform results. This lets the partition completion frontier advance and
releases source-byte accounting exactly once even though channel handoffs are
batched. The same release returns payload storage to its owning poller after
writing or discarding the action. Each poller keeps cleared spare vectors, capped
at the admitted-record limit and 1 MiB of total capacity; individual capacities
over 16 KiB are discarded. Both capacity limits shrink to a smaller source-byte
budget. Spare storage is outside logical source-byte accounting. No native
Kafka message is retained across threads.

## Expression Execution

The startup plan contains immutable compiled `jx::Expression` values shared
across all workers. `$vars` is validated and captured once as an immutable
`jx::OwnedValue` bound through `CompileOptions::constant_binding`. Reusing the
compile options shares its storage across expressions; workers require no
per-record binding setup.

Before workers start, one `jx::InputPlan` borrows the compiled expressions
in drop, tombstone, then projection order. Workers share this immutable plan and
keep one reusable `jx::execution::Workspace` per worker thread to avoid
per-record demand-span allocations.
Each required payload is prepared once: jx validates the complete input and
captures query-sized input demands during that traversal. Predicates and
projection evaluate through stable indices with independent state. General
expressions and deferred array paths execute through the same common IR;
immutable `$vars` reads can participate in those captures. There is no tape,
mutable parsing copy, worker AST compilation, input tree, or jkq acquisition
cache or fallback evaluator. jx owns acquisition and expression semantics.

Each compiled predicate retains its trigger Boolean and diagnostic origin.
Clap value positions merge mixed `if`/`unless` occurrences in command-line
order within each stage; the drop stage precedes the tombstone stage. One
evaluation path requires exactly one Boolean and compares it with the trigger,
without rewriting the expression. Drop and tombstone actions short-circuit
later expressions. Projection consumes
all results before publishing a completion: no results are an error, one
result is one JSON value, and multiple results form one array payload. Explicit
arrays remain single values. Lazy evaluation and serialization failures follow
`--on-eval-error` without publishing a partial projection.

Projection uses `PreparedInput::write_json`, forwarding to jx's complete-result
serializer over the same captures. Borrowed results serialize into a worker byte
buffer without detached values or an intermediate JSON string; failures roll back
the buffer. A JSON-value pass uses `RawJson::write_compact` and retains source byte
length.
After successful serialization, the worker transfers the output buffer into
the action and recycles the consumed source allocation as its next output
buffer, provided its capacity fits the same 16 KiB/source-budget threshold.
Oversized source allocations and partially serialized failed projections are
discarded instead of becoming persistent scratch. Serialized output returns through the writer's release and can become
source storage again, completing the same reuse cycle. Worker scratch is outside
the source-byte admission budget. Exact pass actions transfer the original
bytes unchanged; drops and failures retain unused source storage until release.

See [expression-language.md](expression-language.md) for native jx serialization
and missing-value behavior.

By default, `--drop-tombstones` drops source tombstones before any expression.
Otherwise, input-independent predicates evaluate on source tombstones with
absent input, while payload-dependent predicates and all projections are skipped
so surviving tombstones remain tombstones. Records selected by `--tombstone-if`
or `--tombstone-unless` follow `--drop-tombstones` before projection. An
identity transform also bypasses parsing unless `--on-invalid-json` was supplied
explicitly or a JSON-payload envelope was requested.

### Metadata and Deferred Preparation

Worker scheduling depends on evaluation/output requirements, not on JSON
preparation. Every worker plan retains the same ordered completion path,
including metadata-only plans that never prepare payloads. Identity raw-byte
plans still bypass workers. Native Kafka messages remain poller-confined;
payload copying and bounded admission charges are unchanged.

A conservative source-name precheck (`$meta` or `$eval`) declares the runtime
binding only for expressions that might access it, keeping payload-only
expressions free of lexical scope setup. After compilation, jx's general
`Expression::binding_demand("meta")` eliminates false positives (strings or
comments) and reports either the exact top-level `$meta` fields accessed or
`All` when `$meta` escapes. Transform metadata requirements combine only the
demanded Kafka fields (`key`, `headers`, `timestamp`) with formatter
requirements before copying source metadata into owned records.

A worker lazily encodes only the demanded metadata fields using envelope byte
helpers and validates the compact JSON once into borrowed `jx::RawJson`. The
binding is supplied through fresh `EvaluationOptions` for each reached
expression. The reusable metadata byte buffer is worker-local, outside
source-byte admission, and discarded when its capacity exceeds the existing
16 KiB/source-budget recycling threshold. Unused metadata after short-circuiting
is never encoded.

Default eager validation for non-tombstone records is unchanged, while
input-independent predicates evaluate on source tombstones automatically. With
`--defer-json`, jx's conservative `InputDependency::Independent` proof also
permits absent-input evaluation before payload validation and allows source
tombstones to run payload-dependent predicates and `--project`. Surviving
JSON-value passthrough prepares at serialization. A prepared projection without
runtime bindings retains `PreparedInput::write_json`; bound or absent-input
evaluations use `Evaluation::write_json`, which shares jx's complete-result
serializer, rollback, and evaluation-error precedence. There is one worker
action flow and no poller-side filtering or payload-copy omission.

## Ordering and Output

Compute workers may process records from the same partition concurrently.
Completions enter a per-partition frontier:

```text
next sequence → write or drop → release charge → advance
```

Ahead-of-frontier completions wait in a `BTreeMap`. Once a gap closes, the
writer drains the contiguous range. This preserves source order within each
partition but imposes no order across partitions. `--unordered` writes
completion arrival order instead.

One writer owns stdout. By default, formats and JSON envelopes stream directly
to its buffer, avoiding byte interleaving and an additional record-sized
staging buffer. With `--payload-format`, the writer formats each non-tombstone
action into one reused buffer before applying the final output format. Final
`%s`, `%S`, and `%R` therefore operate on the exact generated payload
independently of JSONata metadata access. Drops produce no bytes, tombstones
bypass payload formatting, and `%L` continues to report the source payload length.
JSON envelope strings use a native safe Rust escaper; output accounting
and I/O error kinds, including broken pipe, are preserved. Broken pipe is normal
pipeline termination. Under `-u`/`--unbuffered`, stdout remains wrapped in its
buffer and flushes once per emitted record.
Optional ISO 8601 envelope timestamps are converted only by the writer, with
range checks before streaming the envelope; source metadata remains numeric.
For a JSON-payload envelope, the writer inserts compact JSON bytes produced by
the worker or projection and labels them with `payloadEncoding: "json"`.

Statistics are disabled by default. Disabled counter updates return before any
atomic operation. When `--stats-interval` is set, one reporter thread samples
relaxed atomic counters and writes per-window differences to stderr; Kafka
pollers and the output writer do no timer or reporting work. The final report
uses the cumulative counters.

## Backpressure and Memory Accounting

Shared atomic admission tracks global records and source bytes across all
consumers. Each poller separately tracks its partition sequences and
per-partition records. Range sharding divides the configured per-partition
limit into fixed local allowances whose sum is at most that limit. Global
record and source-byte admission remain shared, and releases return to the
range owner. `--count-per-partition` is rejected with sharding because local
sequences count one range; the global count remains shared. The byte charge
covers owned bytes copied from the source record:

- payload;
- key, when required;
- header names, header values, and their owned vector slots, when required.

The charge intentionally excludes the worker-local output buffer, evaluation
intermediates, projected output, the writer-local payload-format buffer, and compact pass output for a JSON-payload envelope. It
also excludes librdkafka's native fetch queue, which follows librdkafka's
prefetch configuration. Batch extraction retains at most 31 additional native
messages per poller outside admission; their record sizes and shared native
fetch buffers are not bounded by jkq's source-byte budget. The reader does
not refill while an owned record waits for admission. Those allocations depend
on the input, formats, expressions, and Kafka client settings. Bounded channels,
`--max-inflight-records`, `--max-inflight-per-partition`, and the owned
source-byte admission budget bound queued source work. Batches do not admit
records ahead of those limits. Work and completion channels each hold at most
`ceil(max-inflight-records / 64)` batches and block their producers when full.
Release channels can hold up to `max-inflight-records` messages per poller:
this allows the writer to return every admitted credit without waiting for a
poller that is blocked sending work.

Charges are released only after ordered write or drop. Slow output therefore
propagates pressure back to Kafka, and the reorder buffer cannot hold more
records than admission permits.

When a poller cannot reserve shared or per-partition capacity, it stops polling
its consumer and waits for completions to release capacity. A record already
returned by Kafka is held until it can be admitted. This can temporarily delay
other partitions assigned to the same consumer, but does not affect ordering or
memory bounds.

Because a source record's size is known only after polling, at most one owned
record per consumer may wait outside admitted accounting. A source record
larger than the byte budget is admitted only when no other admitted bytes
remain, preventing deadlock while preserving the runs-alone behavior.

## Termination and Failure

Fixed ranges use exclusive end offsets. Without `-e`, `--follow`, or an
explicit end, every range ends at a snapshot boundary captured once at startup
and never extended. Completion means that the poller has stopped admitting the
range and every admitted partition sequence has crossed its frontier.

The native fetch adapter preserves partition EOF offsets until range handling
has inspected the event. Fixed-end completion compares that delivered offset
with the exclusive end. It does not substitute a later broker watermark:
concurrent appends cannot make a stale EOF finish a future-ended range. EOF can
also cover compacted offsets or transaction control records with no visible
payload. The adapter services ordinary rust-rdkafka callbacks separately.

Global counts atomically stop all admission after the configured number of
input records.
Per-partition counts mark each partition complete independently after its
limit; already admitted records still cross the normal completion frontier.

The first fatal error wins. It triggers shared cancellation, closes the work
path, and drains retained work. The ordered writer emits and flushes preceding
in-order records, emits nothing after the first fatal result, and releases
accounting for every completion. A flush failure never replaces an earlier
fatal error. Poller, worker, and writer panics become pipeline failures rather
than leaving another stage blocked.

During Kafka preparation, a termination signal exits immediately: there is no
admitted work or output to drain, and native metadata calls cannot observe
application cancellation flags. The operating system reclaims native threads,
sockets, and memory without running Rust destructors. An atomic lifecycle gate
orders signals against the startup-to-processing handoff; a recorded startup
signal prevents that handoff. After the handoff, the first signal records its
number before publishing shutdown so admission stops and processing drains.
Any subsequent signal forces immediate exit, even if the first handler has
not finished or a poller, worker, or stdout cannot progress.

## Invariants

- One invocation consumes one topic and directly assigns either explicitly
  selected partitions or every partition discovered at startup.
- Every assigned partition has one consumer owner, except explicit unordered
  range sharding, where each non-overlapping half-open range has one owner.
- JSONata is the only expression language.
- Every successfully transformed non-tombstone input resolves to exactly one
  action.
- One input never expands into multiple output records.
- By default, `--drop-tombstones` drops source tombstones first; otherwise
  input-independent predicates evaluate on source tombstones with absent input,
  while payload-dependent predicates and all projections skip source tombstones
  so survivors remain tombstones. `--defer-json` permits full absent-input
  evaluation including projection of source tombstones.
- Pass-through preserves exact source payload bytes unless the user explicitly
  requests a JSON-payload envelope or payload format.
- Payload formatting applies only to emitted non-tombstone actions and does not
  change their action name.
- Ordering is per partition, never global.
- Count limits apply to admitted input, not emitted output.
- Per-partition count limits apply independently to each assigned partition.
- Tombstones, empty payloads, and JSON `null` remain distinct.
- Channels, admitted record counts, per-partition records, and owned source
  bytes are bounded; JSONata intermediates, projected output, payload-formatted
  output, and compact JSON-payload envelope output are not covered by the byte
  budget.
- stdout is record data; diagnostics and statistics use stderr.
- Errors follow explicit policy and are never silently successful.
