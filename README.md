# jkq

`jkq` is a bounded Kafka JSON processor for shell pipelines. It directly
assigns Kafka partitions, filters or reshapes JSON record values, preserves
Kafka metadata and tombstones, and streams record data to stdout with
predictable per-partition ordering.

Filtering and projection expressions use [JSONata](https://jsonata.org/).
Source metadata is available as `$meta`. Metadata-only predicates (such as
`--keep-if '$meta.key = "user-42"'`) automatically apply to both normal records
and Kafka tombstones; opt-in `--defer-json` additionally skips JSON validation
before metadata drops and lets tombstones evaluate payload expressions or
`--project`. See the [expression contract](docs/expression-language.md#source-metadata-and-deferred-json).

```sh
jkq -b localhost:9092 -t events -p 0 \
  --keep-if 'environment = "production"' \
  --project '{"id": id, "total": $sum(items.price)}' \
  -f '%p\t%o\t%R%s\n'
```

A successfully processed input record produces one of four actions:

- **drop**: write nothing;
- **tombstone**: retain the source metadata with a null Kafka payload;
- **pass**: preserve the exact source value bytes unless a JSON-payload envelope
  is requested;
- **project**: write a compact JSON result.

By default, source Kafka tombstones evaluate metadata-only predicates (such as
`--keep-if '$meta.key = "user-42"'`), bypass payload-dependent predicates and
projections, and remain tombstones if they survive. Note that a single combined
metadata+payload expression depends on the payload and therefore skips
tombstones — split metadata and payload checks into separate flags to filter
tombstones by metadata too. `--drop-tombstones` drops both source tombstones and
records selected by `--tombstone-if` or `--tombstone-unless` before projection.
Records stay in source order within each partition by default; there is no
global order across partitions.

Admission limits bound source work, rather than total process memory. Native
Kafka batches, JSONata intermediates, and expanded output remain outside that
budget. See [memory and native fetch controls](docs/usage.md#parallelism-and-memory)
before processing large records or using a slow output sink.

## What It Is For

Use `jkq` to:

- inspect or export a bounded range from a large JSON topic;
- filter records before sending them to another command;
- preserve source keys, offsets, timestamps, and headers;
- emit compact projections instead of complete documents;
- retain tombstone semantics in text or binary-framed output.

`jkq` is deliberately not a producer, consumer-group client, Kafka
administration suite, service, or general stream-processing framework. It
consumes one topic per invocation through direct partition assignment.

## Install

Install the latest release to `~/.local/bin`:

```sh
curl -fsSL https://raw.githubusercontent.com/jo-cube/jkq/main/scripts/install.sh | sh
```

Install to a custom directory:

```sh
curl -fsSL https://raw.githubusercontent.com/jo-cube/jkq/main/scripts/install.sh | sh -s -- "$HOME/bin"
```

Install a specific version:

```sh
curl -fsSL https://raw.githubusercontent.com/jo-cube/jkq/main/scripts/install.sh | VERSION=v0.5.2 sh
```

Release archives are verified with SHA-256 checksums. Published platforms:

- `linux/amd64`
- `linux/arm64`
- `darwin/arm64`

## Build from Source

Install stable Rust and the native tools required to build bundled librdkafka
and OpenSSL, then run:

```sh
cargo build --release --locked
```

On Unix, this normally requires C and C++ compilers, `make`, Perl, and
`pkg-config`. The executable is written to `target/release/jkq`.

The bundled Kafka client supports gzip, Snappy, LZ4, and Zstandard-compressed
record batches.

Other platforms can build from source.

## Quick Use

Read every current topic partition from the beginning to the end captured at
startup, then exit:

```sh
jkq -b localhost:9092 -t events
```

Keep reading new records until interrupted:

```sh
jkq -b localhost:9092 -t events -o end --follow
```

Add `--consumers 3` to poll disjoint partition subsets with three Kafka
consumers when one consumer does not saturate a multi-partition topic.

Turn logical deletions into Kafka tombstones while preserving the key:

```sh
jkq -b localhost:9092 -t events -p 0 \
  --tombstone-if 'deleted = true' -f '%K%k%R%s'
```

Inspect all records (including tombstones) for one key on a compacted topic:

```sh
jkq -b localhost:9092 -t users \
  --keep-if '$meta.key = "user-42"' -J
```

Pass a strict JSON object to every expression as `$vars`:

```sh
jkq -b localhost:9092 -t events -p 0 \
  --vars '{"tenant":"acme","cutoff":1000}' \
  --keep-if 'tenant = $vars.tenant' \
  --project '{"id": id, "large": amount >= $vars.cutoff}'
```

Write metadata and the post-transform payload as newline-delimited JSON
envelopes:

```sh
jkq -b localhost:9092 -t events -p 0 -J
```

Add `--envelope-payload json` to embed the post-transform payload as JSON
instead of a JSON string.

The default output is `%s\n`. Use `%R%s` or another explicit frame when
payloads may contain newlines or arbitrary bytes.

Use `--payload-format` when selected source metadata must become part of the
payload before final framing:

```sh
jkq -b localhost:9092 -t events -p 0 \
  --payload-format '{"partition":%p,"offset":%o,"payload":%s}' \
  -f '%k\t%S\t%s\n'
```

The final `%S` measures the complete formatted payload. Tombstones bypass
payload formatting and retain length `-1`.

## Documentation

- [Usage](docs/usage.md): offsets, transforms, output, errors, and runtime
  controls.
- [High-throughput patterns](docs/usage.md#high-throughput-patterns): large
  policy sets, output framing, partition scaling, and bounded validation.
- [Expression language](docs/expression-language.md): predicates, projections,
  variables, results, and errors.
- [Architecture](docs/architecture.md): data flow, ownership, ordering, and
  backpressure.
- [Development](docs/development.md): repository shape, checks, tests, and
  contribution boundaries.

## Development

Run the repository checks with:

```sh
make check
```

See [development.md](docs/development.md) before changing observable behavior
or the data path.
