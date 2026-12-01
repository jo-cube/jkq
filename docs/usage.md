# Usage

`jkq` consumes one Kafka topic through direct partition assignment, transforms
JSON values, and writes record data to stdout. `jkq -h` lists the options in
groups (source and range, selection and actions, output, errors, runtime, Kafka
configuration) with the record pipeline and exit codes; `jkq --help` adds the
pipeline details, offset forms, format placeholders, and examples.
`jkq -V` prints the build version.

Jump to [assignment and ranges](#assignment-and-ranges),
[transforms](#transforms), [output](#output), [error policies](#error-policies),
[Kafka configuration](#kafka-configuration),
[parallelism and memory](#parallelism-and-memory),
[high-throughput patterns](#high-throughput-patterns), or
[statistics, signals, and exit status](#statistics-signals-and-exit-status).

`--check` validates the complete local invocation and exits without creating a
Kafka consumer. It checks required arguments, option combinations, partition
selection, config-file syntax, expressions, and output formats. It does not
test broker reachability, authentication, or constraints checked only when a
Kafka client is created. Native property names, types, and enumeration values
are checked locally without creating a client.

## Assignment and Ranges

Brokers and a topic (`-t, --topic`) are required. Supply brokers with `-b,
--brokers`, through `bootstrap.servers` in `-F`, or with `-X`:

```sh
jkq -b localhost:9092 -t events
```

Without `-p, --partition`, jkq discovers and directly assigns every current
topic partition at startup. Partitions added later are not picked up by the
running process. Use `-p 0,2,4-7 -p 9` to select a subset; the option accepts
comma-separated partitions and inclusive ascending ranges, and is repeatable.
Selection order is preserved but does not create a cross-partition output
order. Duplicate, descending, negative, and empty selections are rejected. At
most 100,000 partitions may be assigned. `jkq` does not join a consumer group
or commit offsets; a configured `group.id` is only passed to librdkafka.

`--consumers <n>` distributes the selected partitions round-robin across up to
`n` directly assigned Kafka consumers. The default is one, values must be
between 1 and 128. By default, jkq never creates more consumers than assigned
partitions, and each partition has one consumer for the complete run.

For bounded scans with too few partitions to use the requested consumers,
`--range-sharding` splits each partition's offset interval into disjoint
half-open subranges. It requires `--unordered` and a fixed end: the default
startup end, `--end-offset`, or `e@...`; not `-e` or `--follow`. Ordered runs retain their existing behavior.

```sh
jkq -b localhost:9092 -t events -p 0 \
  --range-sharding --unordered --consumers 4 -f '%p:%o:%s\n'
```

The total consumer count is at most `--consumers`. Extra consumers are divided
as evenly as possible across the selected partitions, then each interval is
split numerically. Small or empty ranges and the per-partition admission limit
can reduce that count. Offset gaps from compaction are allowed; shards may
have unequal amounts of work. Each retained record belongs to exactly one
subrange, but records from different subranges may appear in any order.

Sharded boundaries must already lie within the startup watermarks; a future
end is rejected. `--count-per-partition` is unsupported with range sharding.
`-c` still caps admitted records globally, selecting an unordered subset of the
ranges. Sharding adds independent Kafka clients and can increase broker load
and native prefetch memory. Measure two or four consumers first; more is not
always faster. See the [range-sharding measurements](kafka-range-sharding.md).

The default start is `beginning`. `-o, --offset` accepts:

| Form | Meaning |
|---|---|
| `beginning` | partition low watermark |
| `end` | current high watermark |
| `42` | absolute offset 42 |
| `-100` | 100 records before the current high watermark, clamped to the low watermark |
| `s@1720000000000` | first offset at or after this Unix timestamp in milliseconds |
| `s@2026-01-02T03:04:05Z` | first offset at or after this RFC 3339 / ISO 8601 timestamp |
| `s@-1h` | first offset at or after a relative duration before now (`ms`, `s`, `m`, `h`, `d`) |
| `e@1720000000000` | exclusive timestamp end (also accepts ISO 8601 and relative `-duration` forms) |

A successful timestamp lookup with no matching record resolves to the current
high watermark. A failed partition lookup is a startup error, even with
`--on-kafka-error skip`. Absolute offsets are passed directly to Kafka.
When a fixed end is at or before the start, the partition is an empty range
and completes without polling. Otherwise, an unavailable start is
reported if Kafka rejects it; `jkq` does not reset it to the beginning or end.

By default jkq is bounded: it captures each partition's high watermark at
startup as a fixed exclusive end (the snapshot boundary), reads up to it, and
exits. Records appended after capture are not included. If every partition's
captured range is empty, for example with `-o end`, jkq exits at once and
prints a one-line hint on stderr suggesting `--follow` (`-q` silences it).

End controls (at most one end applies):

- `--end-offset <offset>` sets an exclusive offset end for every assigned
  partition. It cannot be combined with `e@...`.
- `-o e@...` sets an exclusive timestamp end.
- `-e, --exit-at-end` ends each partition at its current end when jkq reaches
  it, rather than the end captured at startup, so records appended while jkq
  reads are included.
- `--follow` never ends; jkq keeps reading new records until interrupted. It
  cannot be combined with `-e`, `--end-offset`, `e@...`, or `--range-sharding`.

Count limits apply with any end:

- `-c, --count <n>` stops after admitting `n` input records across all
  partitions. Tombstones and records later dropped still count.
- `--count-per-partition <n>` stops each partition after admitting `n` input
  records from that partition. It cannot be combined with `--count`; tombstones
  and records later dropped still count.

All start and end positions apply to every assigned partition.

An explicit end ahead of the current log waits until the delivered partition EOF
or a record reaches that exclusive boundary. EOF uses the offset carried by the
Kafka event, so later appends cannot make an earlier EOF finish the range.
With `isolation.level=read_committed`, startup ends are queried at the last
stable offset and exclude open transactions. An explicit end beyond that offset
can wait until a transaction commits or aborts. Ranges are offset boundaries,
not wall-clock deadlines.

## Transforms

Transform options are compiled before consumption:

```sh
jkq -b localhost:9092 -t events -p 0 \
  --vars '{"tenant":"acme","cutoff":1000,"statuses":["open","pending"]}' \
  --keep-if 'tenant = $vars.tenant and status in $vars.statuses' \
  --tombstone-if 'deleted = true' \
  --project '{
    "id": id,
    "size": amount >= $vars.cutoff ? "large" : "small",
    "owner": owner.name ?? owner.id ?? "unknown"
  }'
```

All expressions use native [JSONata](https://jsonata.org/) syntax and semantics.
A value that starts with `@` is read from that UTF-8 file instead, for every
predicate, `--project`, and `--vars`: `--keep-if @active.jsonata`,
`--project @shape.jsonata`, `--vars @policy.json`. No JSONata expression or
JSON object starts with `@`, so inline values need no escaping. File-sourced
predicates keep their command-line position among inline predicates, and
diagnostics name the file, for example `--keep-if @active.jsonata #1`.

`--vars <object>` accepts one strict JSON object and binds it as `$vars` for
every expression; `--vars @path` reads it from a file. File errors, invalid
UTF-8, invalid JSON, and non-object roots are startup errors and are also
rejected by `--check`.
Expressions access values through paths such as `$vars.tenant`,
`$vars.policy.cutoff`, and `$vars["non-identifier"]`. Referencing `$vars`
without supplying it evaluates as JSONata `Undefined`.

For each non-tombstone input, `jkq`:

1. evaluates `--keep-if` and `--drop-if` predicates together in command-line
   order, dropping the record on the first trigger;
2. evaluates `--tombstone-if` and `--tombstone-unless` predicates together in
   command-line order, tombstoning the record on the first trigger, or dropping
   it when `--drop-tombstones` is set;
3. applies the optional `--project` expression to surviving records;
4. otherwise passes the source payload through, preserving its exact bytes
   unless `--envelope-payload json` is selected.

All predicate options are repeatable. `--drop-if` and `--tombstone-if` trigger
only on Boolean `true`; `--keep-if` and `--tombstone-unless` trigger only on
Boolean `false`. Missing, null, and non-Boolean results are
evaluation errors. Each stage stops at its first trigger, and the drop stage
always runs before the tombstone stage. JSONata truthiness is not applied at
this external boundary. In JSONata, comparing a missing field with `!=` (such as
`tenant != "acme"`) evaluates to `false`, which silently keeps records missing
that field; prefer positive filters like `--keep-if 'tenant = "acme"'` or
`--drop-if '$not(tenant = "acme")'`.

**Source tombstones and metadata predicates:**

- `--drop-tombstones` drops both source Kafka tombstones and predicate-generated
  tombstones immediately.
- Otherwise, predicates proven independent of the payload (such as
  `--keep-if '$meta.key = "user-42"'`) evaluate on source tombstones by default,
  so filtering a compacted topic by key or metadata drops tombstones for other
  keys without requiring `--defer-json`.
- Payload-dependent predicates and `--project` skip source tombstones by
  default, so surviving tombstones remain tombstones instead of failing or being
  rewritten into JSON.
- **Combined metadata+payload expressions:** a single predicate that inspects
  both metadata and payload (such as
  `--keep-if '$meta.key = "user-42" and status = "active"'`) depends on the
  payload and therefore skips source tombstones. Split metadata and payload
  checks into separate flags when you want tombstones filtered by metadata too:

```sh
jkq -b localhost:9092 -t users \
  --keep-if '$meta.key = "user-42"' \
  --keep-if 'status = "active"' \
  --project '{"id": id, "status": status}' -J
```

Projection results use native jx compact JSON serialization. Zero emitted
results, function values (including regex functions), and serialization failures
are evaluation errors. A result sequence with multiple items is one JSON array
payload, never multiple output records. See [expression-language.md](expression-language.md)
for the complete jkq-to-JSONata integration contract and links to the language
reference.

`$meta` exposes source topic, partition, exact decimal-string offset, timestamp
and type, binary-safe key and headers, original `valueLength`, and
`isTombstone`, without replacing the payload root. Use `--defer-json` to skip
validating payload JSON before metadata-only drops (for example over mixed or
non-JSON topics), or to evaluate payload-dependent predicates and `--project`
over source tombstones with absent input. `--drop-tombstones` still takes
precedence. This mode changes validation and error ordering; see
[source metadata and deferred JSON](expression-language.md#source-metadata-and-deferred-json)
for field encodings, absent-input semantics, and error-policy details.

```sh
jkq -b localhost:9092 -t events --defer-json \
  --drop-if '$meta.partition = 2' \
  --project '{"offset": $meta.offset, "bytes": $meta.valueLength}'
```

## Output

stdout contains record data only. Diagnostics and statistics go to stderr.

Formatting follows one of two paths:

```text
Kafka record -> action -> [--payload-format] -> -f -> stdout
Kafka record -> action -> -J                    -> stdout
```

The default format is `%s\n`. `-f, --format` accepts these placeholders:

| Placeholder | Value |
|---|---|
| `%o` | source offset |
| `%k` | source key bytes |
| `%K` | source key byte length, or `-1` for null |
| `%s` | post-transform payload bytes |
| `%S` | post-transform payload byte length, or `-1` for a tombstone |
| `%L` | source payload byte length, or `-1` for a source tombstone |
| `%R` | four-byte big-endian signed payload length |
| `%t` | source topic |
| `%p` | source partition |
| `%T` | source timestamp in milliseconds, or `-1` |
| `%h` | source headers |
| `%a` | emitted action: `tombstone`, `pass`, or `project` |
| `%%` | literal `%` |

The `-f` placeholder vocabulary and default consumer behavior are a superset
of kcat's: jkq supports every kcat placeholder above and adds `%L` and `%a`.
This guarantee does not include kcat's `-Z` null rendering or its permissive
numeric and unknown escape handling.

Format literals support `\n`, `\r`, `\t`, `\\`, and `\xNN`. Unsupported or
incomplete placeholders and escapes fail before consumption.

`%h` writes comma-separated `name=value` pairs in source order. A null header
value is `NULL`; an empty value writes nothing after `=`. This representation
is not binary-safe.

Payload lengths distinguish values that look identical through `%s`:

| Payload | `%s` | `%S` | `%R` |
|---|---|---:|---|
| Kafka or generated tombstone | empty | `-1` | signed big-endian `-1` |
| empty byte payload | empty | `0` | signed big-endian `0` |
| source or projected JSON `null` | `null` | `4` | signed big-endian `4` |

`%R` rejects a payload larger than `i32::MAX` bytes.
`%L` is independent of the emitted action: projecting or tombstoning a
non-tombstone input still reports the original payload length.

### Payload formatting

`--payload-format <format>` builds a new payload from each emitted
non-tombstone action before `-f` writes the record. It accepts the same
placeholders and escapes as `-f`:

```sh
jkq -b localhost:9092 -t events -p 0 \
  --payload-format '{"partition":%p,"offset":%o,"payload":%s}' \
  -f '%k\t%S\t%s\n' \
  | pbl apply events --format kcat
```

Inside `--payload-format`, `%s`, `%S`, and `%R` refer to the payload selected by
the action: exact source bytes for pass or compact JSON for project. The
resulting bytes become the post-transform payload seen by `-f`, so the outer
`%S` and `%R` include selected metadata and literals as well as the action
payload. An empty payload format produces a non-tombstone payload of length
zero. `%L` always reports the source payload length.

Dropped records still produce no output. Source and generated tombstones
bypass `--payload-format`, so final `%S` remains `-1` and `%R` remains signed
big-endian `-1`. The action reported by `%a` does not change. This preserves
delete streams such as `-f '%k\t%S\t%s\n'` while allowing selected metadata
to be placed in non-tombstone payloads.

`--payload-format` cannot be combined with `-J`. Use the JSON envelope when the
complete binary-safe metadata schema is required. Raw `%k` and `%h` output is
not JSON escaped, so do not place them in JSON literals unless their bytes are
known to be safe.

### JSON envelopes

`-J, --json-envelope` writes one compact, newline-terminated JSON object per
emitted record and cannot be combined with `-f`. Its binary-safe schema is
specific to jkq and is not schema-compatible with kcat's `-J`:

```json
{"topic":"events","partition":0,"offset":42,"timestamp":null,"timestampType":null,"key":"key","keyEncoding":"utf8","keyLength":3,"headers":[],"action":"project","payload":"{\"id\":1}","payloadEncoding":"utf8","payloadLength":8}
```

By default, keys, header values, and payloads are strings rather than embedded
JSON. Valid UTF-8 uses encoding `"utf8"`; other bytes use RFC 4648 base64 and
encoding `"base64"`. Null uses a JSON null value, null encoding, and length
`-1`. This keeps pass-through bytes exact and represents invalid JSON handled
with the `pass` policy without changing the schema.

`--envelope-payload json` embeds the post-transform payload as a JSON value:

```json
{"topic":"events","partition":0,"offset":42,"timestamp":null,"timestampType":null,"key":"key","keyEncoding":"utf8","keyLength":3,"headers":[],"action":"project","payload":{"id":1},"payloadEncoding":"json","payloadLength":8}
```

A projected payload reuses the compact JSON already produced by JSONata. A
pass-through payload is validated once and compacted by the worker. Whitespace
outside strings is removed; number and escape spelling and duplicate members
are retained. A multiline input still produces one envelope line. For a pass
action, `payloadLength` remains the source payload byte length; for a project action, it is the compact projected byte length. The
source text `null` and a projected JSON `null` have payload `null`, encoding
`"json"`, and length `4`; a tombstone has payload `null`, null encoding, and
length `-1`.

JSON-payload envelopes force JSON validation even when no expressions are used.
They cannot be combined with `--on-invalid-json pass`, because every emitted
non-tombstone payload must retain the JSON-value schema.

Envelope `timestamp` is an integer Unix epoch millisecond count by default
(`--timestamp-format ms`). `-J --timestamp-format iso8601` instead emits a UTC string such as
`"2024-01-02T03:04:05.006Z"`, always with three fractional-second digits and
trailing `Z`. Missing timestamps remain `null`, and `timestampType` is unchanged.
ISO output supports years `0000` through `9999`, including pre-epoch dates;
a timestamp outside that range fails output before any bytes of that envelope
are written. Numeric output retains the full signed 64-bit millisecond range.
The option requires `-J`; `%T` and `$meta.timestamp` remain numeric.

Available timestamp types are `"createTime"` and `"logAppendTime"`. Envelope
headers contain `name`, `value`, `valueEncoding`, and `valueLength` in source
order. Envelope field order and framing are compatibility-sensitive and covered
by byte-exact tests.

`-u, --unbuffered` flushes after every emitted record. Use it only when latency
matters more than throughput.

## Error Policies

Errors fail the process by default. Per-record policies can convert supported
failures into an explicit action:

| Option | Values |
|---|---|
| `--on-invalid-json` | `fail`, `drop`, `tombstone`, `pass` |
| `--on-eval-error` | `fail`, `drop`, `tombstone` |
| `--on-kafka-error` | `fail`, `skip` |

`pass` preserves the original payload exactly. It cannot be selected for
invalid JSON with `--envelope-payload json`. Fatal Kafka state errors and
offset errors reported while polling remain fatal even when
`--on-kafka-error skip` is selected.

JSONata compile errors are command-line errors. Runtime evaluation errors name
the failing drop predicate, tombstone predicate, or projection. The pipeline
adds topic, partition, and offset context. `jkq` does not automatically add
source payload contents, but native messages deliberately produced by JSONata
expressions, such as `$error()` and `$assert()` messages, are preserved and may
contain record data.

Without `--defer-json`, when `--on-invalid-json` is omitted and no expression
needs JSON, the identity path does not parse payloads. Supplying the option
explicitly forces JSON validation, including for an otherwise identity transform.

## Kafka Configuration

`-F, --config <path>` reads librdkafka properties as `key=value` lines. Blank
lines and lines beginning with `#` are ignored. `-X, --property key=value` is
repeatable; later values replace earlier values of the same property. The broker
alias `metadata.broker.list` is accepted, but cannot be combined with
`bootstrap.servers` unless `-b` overrides both. Dedicated `-b` brokers take
precedence over the file and properties, including either alias. For `-X`,
everything after the first `=` is the property
value, including surrounding whitespace. Malformed properties report the
required `key=value` syntax and, for config files, the path and line number;
they do not echo the property contents.

`jkq` owns these properties and rejects attempts to set them:

```text
auto.offset.reset
enable.auto.commit
enable.auto.offset.store
enable.partition.eof
```

TLS client authentication uses the standard librdkafka property names, so the
same connection settings used with kcat can be supplied in a configuration
file:

```properties
security.protocol=SSL
ssl.ca.location=/path/to/ca.pem
ssl.certificate.location=/path/to/client.pem
ssl.key.location=/path/to/client.key
```

```sh
jkq -F kafka.properties -t events -p 0
```

The official build includes TLS and client certificates through vendored
OpenSSL, plus SASL/PLAIN and SCRAM-SHA-256/512. It does not include
GSSAPI/Kerberos or automatic OAuth/OIDC token retrieval. Additional native
properties can be passed through with `-F` or `-X` unless listed as owned
above; configuration cannot enable features omitted at build time.

There is no implicit configuration-file discovery.

jkq sets `fetch.queue.backoff.ms=100` unless overridden through `-F` or `-X`.
Other fetch and prefetch properties retain librdkafka defaults. The partition
fetch alias `max.partition.fetch.bytes` is accepted; supplying both it and
`fetch.message.max.bytes` is an error because native configuration order would
otherwise make their precedence ambiguous.

Native queues are separate from the source-byte budget. Smaller
`queued.max.messages.kbytes`, `fetch.message.max.bytes`, and `fetch.max.bytes`
can reduce read-ahead, but can also reduce throughput. A shorter
`fetch.queue.backoff.ms` can avoid starvation with small queues while increasing
wakeups and, under some slow-output conditions, memory high water. Compare both
fast and slow sinks, compressed and high-entropy inputs, and the intended consumer
count before changing them. These are targets, not hard RSS or record-size limits:
oversize first batches can exceed fetch limits, partition fetches grow for larger
batches, and compression can expand substantially. Arbitrary JSONata output and
intermediates are also outside the source budget. Use process resource limits
when total RSS must have a hard ceiling.

## Parallelism and Memory

`--consumers <n>` controls Kafka polling parallelism across partitions, or
across bounded subranges with `--range-sharding`. Each active consumer has its
own poller thread and direct partition assignment.
Without range sharding, extra consumers help only when multiple partitions
are selected. With range sharding, each consumer has its own fetch,
decompression, and native prefetch queue, even for one source partition.

Ready records are batched, but a partial batch is dispatched before waiting
for more Kafka input. `-u` additionally flushes stdout for each emitted record;
without it the normal stdout buffer can delay small outputs.

JSON evaluation uses a shared pool of worker threads, including parallel
records from the same partition. `--threads N` sets the pool size; the default
`auto` uses, with `cpus` from Rust's available parallelism and `pollers` the
actual active consumer count, `max(1, ceil(cpus / 2), cpus - pollers - 1)`.
This leaves an allowance for polling and output without shrinking evaluation
below half the available CPUs. Either way the pool is capped by
`--max-inflight-records`. `--threads` counts only JSON workers: Kafka pollers
(`--consumers`), the output writer, and librdkafka's own threads are extra.
Identity runs bypass the pool and start no workers.

Output remains ordered within each partition. `--unordered` emits transformed
records as workers complete and removes that guarantee.

These limits bound admitted work:

| Option | Default |
|---|---:|
| `--max-inflight-records` | `8192` |
| `--max-inflight-bytes` | `256MiB` |
| `--max-inflight-per-partition` | `8192` |

Sizes accept bytes or `KiB`, `MiB`, and `GiB`. `--max-inflight-bytes` is an
admission budget for owned source record bytes and copied source metadata: the
payload, key, header names, header values, and owned header slots required by
the output plan. It
does not account for worker output buffers, evaluation intermediates, or
projected output. Those allocations depend on the input and
expressions and are outside this source-byte budget. Payload reuse retains
capacities up to 16 KiB; spare capacity and vector growth can exceed logical
source length. Each poller also
retains at most 1 MiB of cleared spare payload storage, bounded further by the
record limit; both capacity thresholds shrink with a smaller byte budget.

All three limits must be positive. `--max-inflight-per-partition` cannot exceed
`--max-inflight-records`. Global record and byte limits apply across all Kafka
consumers, while the per-partition limit bounds each partition. With range
sharding, that limit is divided into fixed allowances across its subranges;
their sum never exceeds the original limit. A small limit therefore caps shard concurrency.

A source record larger than the byte budget may run alone. When admission
limits are reached, the affected poller stops requesting records from its
consumer and waits for admitted work to drain. A record already returned by
Kafka may wait outside admission, bounded to one record per consumer.
librdkafka's internal prefetch queue is separate and follows its Kafka
configuration. Channels, admitted record counts, per-partition admission, and
owned source-byte accounting remain bounded.

## High-throughput Patterns

High-throughput runs benefit most from keeping the work per input record
predictable. Build with `--release`, test against representative records, and
change one setting at a time rather than assuming that more consumers or larger
buffers will help.

### Use objects for large membership sets

JSONata defines [`in`](https://docs.jsonata.org/comparison-operators) as array
inclusion, which tests values in the right-hand array. For policy sets that may
grow to thousands of entries, encode each set as an object and use the standard
[`$lookup`](https://docs.jsonata.org/object-functions) function to look up the
concatenated key.

For example, `policy.json` can contain:

```json
{
  "whitelist": {
    "acme:123": true,
    "acme:456": true
  },
  "blacklist": {
    "blocked:999": true
  }
}
```

This predicate computes the key once, tombstones blacklisted records, lets the
whitelist override the blacklist, and passes records in neither set:

```sh
jkq -F kafka.properties -t events -p 0-31 \
  --vars @policy.json \
  --tombstone-if '(
    $key := tenant & ":" & account;
    ($lookup($vars.blacklist, $key) = true) and
      $not($lookup($vars.whitelist, $key) = true)
  )' \
  -f '%K\t%k%R%s'
```

The `true` values make membership explicit: a present key compares equal to
`true`, while a missing key does not. Change the Boolean expression when the
sets use different precedence. For example, to pass only whitelisted records
that are not blacklisted, use:

```jsonata
$not($lookup($vars.whitelist, $key) = true) or
  ($lookup($vars.blacklist, $key) = true)
```

Keep related policy in one expression when it shares derived values such as
`$key`. Separate repeated predicates remain useful when an early, cheap
predicate commonly matches and avoids later work. The JSONata
[`&` operator](https://docs.jsonata.org/other-operators) converts non-string
operands to strings; include separators or other disambiguation when different
attribute combinations could otherwise produce the same key.

The variables object is validated once and bound before expression compilation.
Compiled expressions share its immutable storage across workers, with no
per-record binding setup. Static reads and lookups use jx's normal optimizations;
local assignments and dynamic evaluation keep native lexical semantics.

### Preserve bytes and emit only required metadata

When predicates choose between pass and tombstone, omit `--project` unless the
payload must change. Passing preserves the exact source payload and avoids
projection serialization.

jx evaluates predicates and projections against borrowed validated JSON.
Surviving records reuse that validation for every expression; no full input
value tree or fallback evaluator is required. Short-circuiting action
predicates still avoid later expressions and projection serialization.

Object lookups use native JSONata syntax, including concatenated attributes:

```sh
--tombstone-if '$lookup($vars.blacklist, tenant & ":" & account) = true'
```

An absent key is missing, so it does not match `true` or `null`. Use `$exists`
when the policy depends on presence rather than the lookup value.

When only selected metadata must be included in the payload, use
[`--payload-format`](#payload-formatting) instead of a complete JSON envelope.
The final format can then frame the exact generated payload length.

The example format above is compact and stream-decodable: `%K\t` writes a
decimal key length followed by a tab, `%k` writes that many key bytes, and
`%R%s` writes a signed four-byte payload length followed by the payload. A
payload length of `-1` represents a tombstone. Choose a different format when
the downstream protocol has its own framing.

Avoid `--unbuffered` on throughput-oriented runs. JSON envelopes are useful
when their self-describing metadata is required; a focused `-f` format avoids
encoding fields the downstream consumer does not use. JSON-payload envelopes
also compactly serialize pass-through payloads, so use that mode when the
downstream consumer benefits from a typed JSON field.

### Scale consumers with partitions

Evaluator parallelism is automatic. `--consumers` controls Kafka polling and
native fetch/decompression capacity; additional consumers can help when
partitions or range shards provide independent work.

Keep the default per-partition ordering when later records update earlier
records. Use `--unordered` only when completion order is acceptable. If polling
limits a multi-partition run, increase `--consumers` while keeping the existing
worker pool and output writer:

```sh
jkq -F kafka.properties -t events -p 0-23 --consumers 3 \
  -f '%R%s' > records.bin
```

This preserves ordering within every partition; `jkq` never provides global
ordering across partitions. Additional consumers create more broker
connections and poller threads, so compare nearby values rather than assuming
the partition count is the right setting. Adjust the in-flight limits only
when measurements show worker starvation or excessive retained memory.

If large-record runs pause for roughly a second between bursts, inspect
librdkafka's prefetch limits (`queued.min.messages` and
`queued.max.messages.kbytes`) and `fetch.queue.backoff.ms`. The Kafka client
uses the [configured queue backoff](#kafka-configuration) after a fetch queue
exceeds its threshold. Compare nearby backoff values on a bounded range;
shorter backoffs may increase CPU use. These prefetch limits are separate from
jkq's source-byte admission budget.

For ingestion measurements, omit expressions and use `-f ''` to remove stdout
volume. Keep the offset range and Kafka properties fixed, then compare
`--consumers 1`, `2`, `4`, and `8` when enough partitions are available. Each
consumer has independent librdkafka fetch and decompression threads, queues,
and broker connections. Prefetch memory therefore grows with consumer count.

Larger `fetch.message.max.bytes` can reduce fetch overhead, but also increase
prefetch memory and trigger queue backoff. Compare a nearby value such as
`-X fetch.message.max.bytes=8388608` before making it permanent. Increasing
`queued.max.messages.kbytes` alone does not help when fetch queues are empty.

A short range ending exactly at the log high completes from the delivered EOF
offset. Measure a range ending inside the retained log as well, so startup and
termination latency do not distort sustained ingestion throughput. Kafka's
`fetch.wait.max.ms` can affect empty-fetch latency; EOF handling does not query
watermarks. The older [Kafka throughput investigation](kafka-throughput-investigation.md)
records results for an earlier fetch path and defaults.

### Validate a bounded slice first

Use the same expressions, variables, output format, and Kafka properties that
the full run will use. `--check` validates them without connecting to Kafka.
Then process a bounded sample before starting the complete range:

```sh
policy='(
  $key := tenant & ":" & account;
  ($lookup($vars.blacklist, $key) = true) and
    $not($lookup($vars.whitelist, $key) = true)
)'

jkq -F kafka.properties -t events -p 0-31 \
  --count-per-partition 100000 \
  --vars @policy.json \
  --tombstone-if "$policy" \
  --stats-interval 10s \
  -f '%K\t%k%R%s' > sample.bin
```

Check the action counts, output framing, memory use, and downstream behavior.
Statistics add per-record bookkeeping, so compare with them disabled when
measuring maximum throughput.

For Kafka client tuning, use librdkafka's authoritative
[configuration reference](https://github.com/confluentinc/librdkafka/blob/v2.12.1/CONFIGURATION.md)
and [statistics reference](https://github.com/confluentinc/librdkafka/blob/v2.12.1/STATISTICS.md)
for the version currently bundled by jkq.
Pass measured configuration changes through `-F` or `-X`; avoid copying a
generic tuning profile without validating it against the brokers and payloads
used by the run.

## Statistics, Signals, and Exit Status

`--stats` writes a cumulative `jkq: stats total` report to stderr.
`--stats-interval` also writes `jkq: stats window` reports containing only the
activity since the previous report; it accepts positive integer durations with
the same units as `s@-...` offsets: `ms`, `s`, `m`, `h`, or `d`, such as
`500ms`, `5s`, or `1h`. Supplying an interval implies the final cumulative
report. `-q, --quiet` suppresses non-error diagnostics but not explicitly
requested statistics.

`admitted` is the total input-record count. `input_tombstones` and
`input_bytes` describe those inputs; `dropped`, `generated_tombstones`,
`passed`, and `projected` describe their actions. `invalid_json` and
`evaluation_failures` count policy-handled as well as fatal transform issues.
`output_records` and `output_bytes` count successful writes. `elapsed_ms` is
the window length in a periodic report and the complete run time in the final
report.

During Kafka startup, before any records are admitted, the first `SIGINT` or
`SIGTERM` exits immediately with the signal's exit code. Once processing begins,
the first termination signal stops admission, drains admitted records, and
flushes stdout. A second termination signal exits immediately. A downstream
broken pipe is normal, quiet termination.

| Outcome | Exit code |
|---|---:|
| completed range or broken pipe | `0` |
| runtime, Kafka, transform, or output failure | `1` |
| command-line, configuration, or expression error | `2` |
| interrupted by `SIGINT` | `130` |
| terminated by `SIGTERM` | `143` |
