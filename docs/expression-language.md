# Expression Language

`jkq` uses JSONata as its expression language for drop predicates, tombstone
predicates, and projections. The
[JSONata documentation](https://docs.jsonata.org/) defines the language, and
[jsonata-js](https://github.com/jsonata-js/jsonata) is the semantic reference
implementation.

The runtime implementation is the public Rust API of
[`jx`](https://github.com/jo-cube/jx). Expressions use JSONata syntax directly:

```sh
--drop-if 'environment != "production"'
--tombstone-if 'deleted = true'
--project '{"id": id, "total": $sum(items.price)}'
```

JSONata uses bare input paths such as `customer.id`, `=` for equality,
`$`-prefixed built-ins, quoted object keys, and native conditionals, paths,
sequences, functions, variables, and assignments.

## Startup and Record Evaluation

Every configured JSONata expression is compiled once during CLI resolution.
A compilation failure is a command-line error and exits with status 2 before Kafka
consumption. `--check` performs the same compilation and variable validation
without creating a Kafka consumer.

The stages are fixed, independent of flag order or compiler proofs:

1. `--meta-if` evaluates every record without input, including source tombstones.
   Only `$meta` and `$vars` are bound; every gate must return true.
2. Source tombstones are dropped by `--drop-tombstones` or emitted unchanged,
   skipping stages 3–5.
3. JSON is validated once when a payload stage, `-J --envelope-payload json`,
   or `--validate-json` needs it. `--on-invalid-json` selects the failure policy
   and never enables validation by itself.
4. `--keep-if`/`--drop-if` run in command-line order, then `--tombstone-if`,
   then `--tombstone-unless`; the first trigger wins.
5. `--project` reshapes survivors, otherwise exact source bytes pass through
   (JSON-payload envelopes compact them).

A `--meta-if` expression must have jx `InputDependency::Independent`; otherwise
startup fails with exit 2 and a hint to move payload parts to `--keep-if`.
The proof is conservative: uncertain closures or dynamic evaluation can be
rejected even if they only read metadata in practice. Payload predicates,
including metadata-only ones, never see source tombstones. Each successfully
evaluated record produces one action; a sequence never expands into multiple
output records. Workers reuse one borrowed `jx::RawJson` across payload stages;
see [expression execution](architecture.md#expression-execution).

Every expression's statically known `$meta` fields are checked at startup.
An unknown field such as `$meta.kye` fails with exit 2, naming the option and
field. Dynamic access (jx `BindingDemand::All`) skips this check.
A payload predicate that reads only metadata warns that it never sees
source tombstones and suggests `--meta-if`; `-q` silences the warning.

## Source Metadata

`$meta` is an evaluation-local lexical binding. In payload stages, bare paths,
`$`, and `$$` refer to the payload; metadata gates have absent input. Each predicate and projection receives a fresh
binding; local assignments, parameters, closures, and `$eval` follow normal
JSONata lexical rules. `$vars` remains an immutable compile-time binding.

| Field | Representation |
|---|---|
| `topic`, `partition` | source topic string and partition number |
| `offset` | canonical decimal **string**, preserving all signed 64-bit offsets |
| `timestamp` | Unix milliseconds, or JSON null when unavailable |
| `timestampType` | `"createTime"`, `"logAppendTime"`, or JSON null |
| `key`, `keyEncoding`, `keyLength` | same binary-safe fields as the JSON envelope |
| `headers` | ordered array of `{name, value, valueEncoding, valueLength}`; duplicate names retained |
| `valueLength` | original payload byte length; `-1` for a source tombstone, `0` for empty bytes |
| `isTombstone` | whether the source value was Kafka null, regardless of subsequent actions |

Keys and header values are UTF-8 strings with encoding `"utf8"` or padded
base64 strings with encoding `"base64"`. A null byte value has JSON null value
and encoding, and length `-1`; an empty value is `""`, `"utf8"`, and `0`.
Missing nested fields produce JSONata `Undefined`. Offset string equality is exact;
string ordering is lexicographic. Explicit `$number($meta.offset)` uses
JSONata binary64 arithmetic and may lose precision above 2^53.

```sh
--meta-if '$meta.partition != 2' --keep-if 'status = "active"' \
  --project '{"offset": $meta.offset, "length": $meta.valueLength}'
```

Metadata gates never validate payload JSON. Their errors follow
`--on-eval-error`, including `tombstone`, even with `--drop-tombstones`.
Surviving source tombstones keep absent payloads and skip all payload stages.
For metadata-only output over arbitrary bytes, use `-f '%p:%o:%L\n'`.
JSON null, empty bytes, and Kafka tombstones remain distinct.

`--vars @path` must contain a strict JSON object. Invalid JSON and non-object
errors name `--vars` and the path before consumption, including with `--check`.

## Action Predicates

All action predicates require exactly one JSONata Boolean result:

| Option | Triggers on |
|---|---|
| `--drop-if`, `--tombstone-if` | Boolean `true` |
| `--meta-if`, `--keep-if`, `--tombstone-unless` | Boolean `false` |

Missing, null, numbers, strings, arrays, objects, functions, and regular
expressions are evaluation errors governed by `--on-eval-error`; `unless` and
`--keep-if` do not coerce them to false. Expressions are compiled directly
without rewriting through `$not`. Note that in JSONata `missing != "x"` returns
`false`, so `--drop-if 'field != "x"'` keeps records missing `field`; prefer
`--keep-if 'field = "x"'` or `--drop-if '$not(field = "x")'`.

All options are repeatable and accept `@path` to read a UTF-8 expression.
Keep/drop occurrences retain command-line order; tombstone-if occurrences run
before tombstone-unless occurrences. Each stage stops at its first trigger and
skips later stages. `--drop-tombstones` affects source tombstones only.

```sh
--keep-if 'environment = "production"' \
  --drop-if 'disabled = true' \
  --tombstone-unless 'retained = true'
```

Compile and evaluation diagnostics name the option, its file when the value
was `@path`, and its occurrence number (plus `line:column` for compile errors),
for example `--keep-if #1`, `--drop-if @rules.jsonata #2`, or `--project`.

This strict embedding boundary applies only to the final action result. Native
JSONata effective-Boolean rules still apply inside path filters, conditionals,
`and`, `or`, `$boolean`, and other language constructs.

## Projection Results

A successful projection is serialized as compact JSON. JSONata result
sequences with multiple values are serialized as one JSON array payload:

```text
items.price  ->  [2,3]
```

Zero emitted results (including a missing top-level value) are an evaluation
error. One emitted result is serialized as that JSON value; multiple results
are wrapped in one JSON array. An explicit JSON array is a single value,
including an empty array. The entire evaluation and serialization must finish
before a successful action is published, so a late evaluation error cannot
emit a partial record.

Serialization uses jx's shared complete-result serializer through
`PreparedInput::write_json`, `PreparedInput::write_json_with`, or
`Evaluation::write_json`, and native jx value encoding.
Evaluation continues after an encoding failure; a later evaluation error takes
precedence. Borrowed values retain number and escape spelling and duplicate object
members; only whitespace outside strings is removed. Constructed values use jx's native JSON encoding. Retained
missing values inside sequences and non-finite computed numbers serialize as
`null`; function values (including regex functions) fail serialization, also
when nested. There is no additional jkq value-tree compatibility check.

Native jx sequence flattening, missing-value behavior, and object-property
omission apply. A projected JSON `null` is the four-byte payload `null`; it is
not a Kafka tombstone.

## Variables

`--vars` accepts exactly one strict JSON object:

```sh
--vars '{"tenant":"acme","cutoff":1000}'
```

`--vars @path` reads the same object from a UTF-8 file:

```sh
--vars @variables.json
```

File errors, invalid JSON, and non-object roots fail during startup and
`--check`. Expressions access the immutable object as `$vars`, for example
`$vars.tenant` and `$vars.cutoff`.

The object is bound once before compilation through jx immutable bindings and
shared across expressions. Each evaluation has independent state. Local JSONata
assignments and parameters may shadow `$vars` within that expression; closures
and `$eval` retain native lexical semantics. Evaluator state, assignments, the
root document, and local rebinding do not carry into another expression or
input record.

## Numbers

jx borrows JSON number tokens until computation needs IEEE-754 `f64` values.
Projecting the input token `9007199254740993` preserves it exactly. Arithmetic
on that value can lose precision. Computed numbers use jx's compact binary64
encoding.

## Errors and Upstream Deviations

Invalid UTF-8 or malformed JSON follows `--on-invalid-json`. JSONata runtime
failures, strict predicate-result failures, empty projections, non-JSON
results, and serialization failures follow `--on-eval-error`. Runtime errors
identify the drop predicate, tombstone predicate, or projection and are
wrapped with topic, partition, and offset by the pipeline. `jkq` does not
automatically add source payload contents to diagnostics. Native messages
deliberately produced by JSONata expressions, including `$error()` and
`$assert()` messages, are preserved and may contain record data.

jkq exposes jx compiler, validator, evaluator, and serializer diagnostics,
including available byte offsets. Dependency semantics are used directly.

Intentional changes from the former jsonata-core integration include:

- `$lookup` of an absent key is missing rather than JSON `null`; projecting it
  is an empty-result error, and comparing it with `null` returns false.
- Missing operands follow jx comparisons: both `missing = null` and
  `missing != null` return false. Use `$exists` to test presence.
- Borrowed compact output preserves tokens and duplicate members instead of
  parsing and re-encoding the entire JSON tree.
- Retained missing sequence entries and non-finite computed results use jx's
  native `null` serialization.
- Regex literals in object constructors compile successfully; serialization
  still rejects a function-valued result.
