use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use chrono::DateTime;
use clap::{Arg, ArgAction, ArgMatches, Args, Command, FromArgMatches, Parser, ValueEnum};

use crate::{
    output::{CompiledFormat, OutputRequirements, TimestampFormat},
    transform::{
        ExpressionSource, PredicateSource, TransformPlan, build_plan,
        jsonata::{ErrorPolicies, EvaluationPolicy, InvalidJsonPolicy},
    },
};

const DEFAULT_MAX_INFLIGHT_RECORDS: usize = 8_192;
const DEFAULT_MAX_INFLIGHT_BYTES: &str = "256MiB";
const DEFAULT_MAX_INFLIGHT_PER_PARTITION: usize = 8_192;
const MAX_CONSUMERS: usize = 128;
pub(crate) const MAX_ASSIGNED_PARTITIONS: usize = 100_000;

const SOURCE: &str = "Source and range";
const SELECTION: &str = "Selection and actions (JSONata; predicates must return true or false)";
const OUTPUT: &str = "Output";
const ERRORS: &str = "Errors (per record)";
const RUNTIME: &str = "Runtime";
const KAFKA: &str = "Kafka configuration";

const ABOUT: &str = "\
Read a range of one Kafka topic, filter and reshape JSON records, and write
them to stdout.";

const LONG_ABOUT: &str = "\
Read a range of one Kafka topic, filter and reshape JSON records, and write
them to stdout. By default every partition is read from the beginning to the
end captured at startup, then jkq exits. Order is kept within each partition.
Expression and --vars values starting with @ are read from that file.";

const AFTER_HELP: &str = "\
Pipeline: --meta-if → tombstones → JSON validation → keep/drop → tombstone-if/-unless → project → output
Exit: 0 done, 1 runtime error, 2 usage/config/compile error, 130/143 signal";

const AFTER_LONG_HELP: &str = "\
Pipeline: --meta-if → tombstones → JSON validation → keep/drop → tombstone-if/-unless → project → output
  1. --meta-if sees every record, including source tombstones, without parsing
     JSON. Only $meta and $vars are bound; all gates must return true.
  2. Source tombstones are dropped with --drop-tombstones, otherwise emitted
     unchanged; they skip JSON validation, payload predicates and --project.
  3. JSON is validated once when a payload stage, JSON-payload envelope, or
     --validate-json needs it. --on-invalid-json selects the failure policy.
  4. --keep-if/--drop-if run in command-line order, then --tombstone-if, then
     --tombstone-unless; the first trigger wins.
  5. --project reshapes surviving records; otherwise exact source bytes pass.

JSONata:
  Predicates must return true or false; missing != \"x\" is false, so prefer
  positive checks such as --keep-if 'tenant = $vars.tenant'.
  $meta: topic, partition, offset (decimal string), timestamp (ms|null),
  timestampType, key, keyEncoding, keyLength,
  headers ([{name,value,valueEncoding,valueLength}]), valueLength (-1 for
  tombstones), isTombstone. Unknown static $meta fields are startup errors;
  dynamic access is unchecked. $vars: the --vars object.
  Metadata-only payload predicates warn: use --meta-if to see tombstones too.
  -q silences these warnings.

Offsets (-o):
  beginning | end | N | -N (N before the end)
  s@TIME   start at the first record at or after TIME
  e@TIME   exclusive end timestamp
  TIME is epoch milliseconds, ISO 8601, or -DURATION (ms, s, m, h, d)

Format placeholders (-f, --payload-format):
  %t topic  %p partition  %o offset  %T timestamp ms (-1)  %a action
  %k key  %K key length (-1)  %h headers  %% literal %
  %s post-transform payload  %S payload length (-1 tombstone)
  %L source length  %R 4-byte big-endian payload length

Examples:
  # Bounded export of a topic as NDJSON
  jkq -b localhost:9092 -t events > events.ndjson
  # All records, tombstones included, for one key on a compacted topic
  jkq -b localhost:9092 -t users --meta-if '$meta.key = \"user-42\"' -J
  # Policy tombstoning with $vars, binary framed
  jkq -b localhost:9092 -t events --vars @policy.json \\
    --tombstone-if '$lookup($vars.blacklist, tenant) = true' -f '%K\\t%k%R%s'
  # Last hour of production events without tombstones
  jkq -b localhost:9092 -t events -o s@-1h --drop-tombstones \\
    --keep-if 'environment = \"production\"'
  # Tail new records forever
  jkq -b localhost:9092 -t events -o end --follow -u

Exit: 0 done, 1 runtime error, 2 usage/config/compile error, 130/143 signal";

#[derive(Debug, Parser)]
#[command(
    version,
    about = ABOUT,
    long_about = LONG_ABOUT,
    override_usage = "jkq -b BROKERS -t TOPIC [OPTIONS]",
    after_help = AFTER_HELP,
    after_long_help = AFTER_LONG_HELP,
    disable_help_flag = true,
    disable_version_flag = true,
    max_term_width = 100
)]
pub struct RawCli {
    /// Bootstrap servers (or bootstrap.servers in -F/-X)
    #[arg(short = 'b', long, value_name = "LIST", help_heading = SOURCE)]
    brokers: Option<String>,
    /// Topic to read
    #[arg(short = 't', long, value_name = "TOPIC", help_heading = SOURCE)]
    topic: String,
    /// Partitions, e.g. 0,2,4-7; repeatable [default: all]
    #[arg(
        short = 'p',
        long = "partition",
        value_name = "SET",
        allow_negative_numbers = true,
        help_heading = SOURCE
    )]
    partitions: Vec<String>,
    /// beginning|end|N|-N|s@TIME, and end e@TIME [default: beginning]
    #[arg(
        short = 'o',
        long = "offset",
        value_name = "POS",
        allow_hyphen_values = true,
        help_heading = SOURCE
    )]
    offsets: Vec<String>,
    /// Exclusive end offset for every partition
    #[arg(long, value_name = "N", allow_hyphen_values = true, help_heading = SOURCE)]
    end_offset: Option<i64>,
    /// Stop at each partition's current end, not the startup end
    #[arg(short = 'e', long, help_heading = SOURCE)]
    exit_at_end: bool,
    /// Never stop; keep reading new records
    #[arg(
        long,
        conflicts_with_all = ["exit_at_end", "end_offset", "range_sharding"],
        help_heading = SOURCE
    )]
    follow: bool,
    /// Stop after reading N records (counted before filtering)
    #[arg(short = 'c', long, value_name = "N", help_heading = SOURCE)]
    count: Option<u64>,
    /// Stop each partition after reading N records
    #[arg(long, value_name = "N", conflicts_with = "count", help_heading = SOURCE)]
    count_per_partition: Option<u64>,
    /// Keep records where metadata EXPR is true; repeatable, never parses JSON
    #[arg(long, value_name = "EXPR", help_heading = SELECTION)]
    meta_if: Vec<String>,
    /// Drop source Kafka tombstones after --meta-if
    #[arg(long, help_heading = SELECTION)]
    drop_tombstones: bool,
    #[command(flatten)]
    predicates: PredicateArgs,
    /// Replace the payload with EXPR's JSON result
    #[arg(long, value_name = "EXPR", help_heading = SELECTION)]
    project: Option<String>,
    /// JSON object bound as $vars
    #[arg(long, value_name = "OBJECT|@PATH", help_heading = SELECTION)]
    vars: Option<String>,
    /// Validate JSON even when no payload stage needs it
    #[arg(long, help_heading = SELECTION)]
    validate_json: bool,
    /// kcat placeholders %t %p %o %T %k %K %h %s %S %R %L %a
    #[arg(
        short = 'f',
        long,
        value_name = "FMT",
        default_value = "%s\\n",
        conflicts_with = "json_envelope",
        help_heading = OUTPUT
    )]
    format: String,
    /// Build the payload from placeholders before -f
    #[arg(
        long,
        value_name = "FMT",
        conflicts_with = "json_envelope",
        help_heading = OUTPUT
    )]
    payload_format: Option<String>,
    /// One JSON object per record (jkq schema, not kcat's)
    #[arg(short = 'J', long, conflicts_with = "format", help_heading = OUTPUT)]
    json_envelope: bool,
    /// Payload as a string or embedded JSON
    #[arg(
        long,
        value_enum,
        value_name = "string|json",
        default_value = "string",
        hide_possible_values = true,
        requires = "json_envelope",
        help_heading = OUTPUT
    )]
    envelope_payload: EnvelopePayload,
    /// Envelope timestamps
    #[arg(
        long,
        value_enum,
        value_name = "ms|iso8601",
        default_value = "ms",
        hide_possible_values = true,
        requires = "json_envelope",
        help_heading = OUTPUT
    )]
    timestamp_format: RawTimestampFormat,
    /// Flush after every record
    #[arg(short = 'u', long, help_heading = OUTPUT)]
    unbuffered: bool,
    /// [default: fail]
    #[arg(
        long,
        value_enum,
        value_name = "fail|drop|tombstone|pass",
        hide_possible_values = true,
        help_heading = ERRORS
    )]
    on_invalid_json: Option<RawInvalidJsonPolicy>,
    #[arg(
        long,
        value_enum,
        value_name = "fail|drop|tombstone",
        default_value_t = RawEvaluationPolicy::Fail,
        hide_possible_values = true,
        help_heading = ERRORS
    )]
    on_eval_error: RawEvaluationPolicy,
    #[arg(
        long,
        value_enum,
        value_name = "fail|skip",
        default_value_t = KafkaErrorPolicy::Fail,
        hide_possible_values = true,
        help_heading = ERRORS
    )]
    on_kafka_error: KafkaErrorPolicy,
    /// Kafka consumers polling in parallel
    #[arg(long, value_name = "N", default_value_t = 1, help_heading = RUNTIME)]
    consumers: usize,
    /// Split each range across consumers (needs --unordered)
    #[arg(long, help_heading = RUNTIME)]
    range_sharding: bool,
    /// Emit in completion order
    #[arg(long, help_heading = RUNTIME)]
    unordered: bool,
    /// JSON worker threads
    #[arg(
        long,
        value_name = "N",
        default_value = "auto",
        value_parser = parse_threads,
        help_heading = RUNTIME
    )]
    threads: WorkerThreads,
    #[arg(
        long,
        value_name = "N",
        default_value_t = DEFAULT_MAX_INFLIGHT_RECORDS,
        help_heading = RUNTIME
    )]
    max_inflight_records: usize,
    /// Source bytes admitted, not RSS
    #[arg(
        long,
        value_name = "SIZE",
        default_value = DEFAULT_MAX_INFLIGHT_BYTES,
        value_parser = parse_size,
        help_heading = RUNTIME
    )]
    max_inflight_bytes: usize,
    #[arg(
        long,
        value_name = "N",
        default_value_t = DEFAULT_MAX_INFLIGHT_PER_PARTITION,
        help_heading = RUNTIME
    )]
    max_inflight_per_partition: usize,
    /// Final counters on stderr
    #[arg(long, help_heading = RUNTIME)]
    stats: bool,
    /// Periodic counters, e.g. 5s
    #[arg(
        long,
        value_name = "DURATION",
        value_parser = parse_duration,
        help_heading = RUNTIME
    )]
    stats_interval: Option<Duration>,
    /// Only errors on stderr
    #[arg(short = 'q', long, help_heading = RUNTIME)]
    quiet: bool,
    /// librdkafka key=value file (no implicit discovery)
    #[arg(short = 'F', long, value_name = "PATH", help_heading = KAFKA)]
    config: Option<PathBuf>,
    /// librdkafka property; repeatable, later wins
    #[arg(short = 'X', long = "property", value_name = "KEY=VALUE", help_heading = KAFKA)]
    properties: Vec<String>,
    /// Validate everything locally, do not connect
    #[arg(long, help_heading = KAFKA)]
    check: bool,
    /// Help (--help adds pipeline, offsets and examples)
    #[arg(short = 'h', long, action = ArgAction::Help, help_heading = KAFKA)]
    help: Option<bool>,
    /// Version
    #[arg(short = 'V', long, action = ArgAction::Version, help_heading = KAFKA)]
    version: Option<bool>,
}

#[derive(Debug)]
struct RawPredicate {
    value: String,
    flag: &'static str,
    trigger: bool,
    ordinal: usize,
}

impl RawPredicate {
    fn resolve(self) -> Result<PredicateSource, String> {
        let expression = read_value(self.flag, self.value)?;
        Ok(PredicateSource {
            source: expression.source,
            trigger: self.trigger,
            origin: format!("{} #{}", expression.origin, self.ordinal),
        })
    }
}

/// Reads `@PATH` values as UTF-8 files; the origin names the option and file.
fn read_value(flag: &str, value: String) -> Result<ExpressionSource, String> {
    match value.strip_prefix('@') {
        Some(path) => Ok(ExpressionSource {
            source: fs::read_to_string(path)
                .map_err(|error| format!("cannot read --{flag} {value}: {error}"))?,
            origin: format!("--{flag} {value}"),
        }),
        None => Ok(ExpressionSource {
            source: value,
            origin: format!("--{flag}"),
        }),
    }
}

#[derive(Debug)]
struct PredicateArgs {
    drops: Vec<RawPredicate>,
    tombstones: Vec<RawPredicate>,
}

const DROP_PREDICATES: &[(&str, &str, bool, &str)] = &[
    (
        "keep_if",
        "keep-if",
        false,
        "Keep records where EXPR is true; repeatable",
    ),
    (
        "drop_if",
        "drop-if",
        true,
        "Drop records where EXPR is true; repeatable",
    ),
];

const TOMBSTONE_PREDICATES: &[(&str, &str, bool, &str)] = &[
    (
        "tombstone_if",
        "tombstone-if",
        true,
        "Emit a tombstone where EXPR is true; repeatable",
    ),
    (
        "tombstone_unless",
        "tombstone-unless",
        false,
        "Emit a tombstone where EXPR is false; repeatable",
    ),
];

impl Args for PredicateArgs {
    fn augment_args(mut command: Command) -> Command {
        for &(id, flag, _, help) in DROP_PREDICATES.iter().chain(TOMBSTONE_PREDICATES) {
            command = command.arg(
                Arg::new(id)
                    .long(flag)
                    .value_name("EXPR")
                    .num_args(1)
                    .action(ArgAction::Append)
                    .value_parser(clap::value_parser!(String))
                    .help(help)
                    .help_heading(SELECTION),
            );
        }
        command
    }

    fn augment_args_for_update(command: Command) -> Command {
        Self::augment_args(command)
    }
}

impl FromArgMatches for PredicateArgs {
    fn from_arg_matches(matches: &ArgMatches) -> Result<Self, clap::Error> {
        Ok(Self {
            drops: ordered_predicates(matches, DROP_PREDICATES),
            tombstones: TOMBSTONE_PREDICATES
                .iter()
                .flat_map(|option| ordered_predicates(matches, std::slice::from_ref(option)))
                .collect(),
        })
    }

    fn update_from_arg_matches(&mut self, matches: &ArgMatches) -> Result<(), clap::Error> {
        let updated = Self::from_arg_matches(matches)?;
        if DROP_PREDICATES
            .iter()
            .any(|(id, ..)| matches.contains_id(id))
        {
            self.drops = updated.drops;
        }
        if TOMBSTONE_PREDICATES
            .iter()
            .any(|(id, ..)| matches.contains_id(id))
        {
            self.tombstones = updated.tombstones;
        }
        Ok(())
    }
}

fn ordered_predicates(
    matches: &ArgMatches,
    options: &[(&str, &'static str, bool, &str)],
) -> Vec<RawPredicate> {
    let mut predicates: Vec<_> = options
        .iter()
        .flat_map(|&(id, flag, trigger, _)| {
            matches
                .indices_of(id)
                .into_iter()
                .flatten()
                .zip(matches.get_many::<String>(id).into_iter().flatten())
                .enumerate()
                .map(move |(ordinal, (position, value))| {
                    (
                        position,
                        RawPredicate {
                            value: value.clone(),
                            flag,
                            trigger,
                            ordinal: ordinal + 1,
                        },
                    )
                })
        })
        .collect();
    // clap retains each value's argv position even when option names differ.
    predicates.sort_unstable_by_key(|(position, _)| *position);
    predicates
        .into_iter()
        .map(|(_, predicate)| predicate)
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum RawInvalidJsonPolicy {
    Fail,
    Drop,
    Tombstone,
    Pass,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum RawEvaluationPolicy {
    Fail,
    Drop,
    Tombstone,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum RawTimestampFormat {
    Ms,
    Iso8601,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum KafkaErrorPolicy {
    Fail,
    Skip,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum EnvelopePayload {
    /// Encode bytes as a UTF-8 or base64 string; does not force JSON parsing
    String,
    /// Embed valid JSON; forces validation and compacts pass-through payloads
    Json,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StartPosition {
    Beginning,
    End,
    Absolute(i64),
    RelativeToEnd(u64),
    TimestampMillis(i64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EndPosition {
    ExclusiveOffset(i64),
    TimestampMillis(i64),
    Snapshot,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerThreads {
    Auto,
    Exact(usize),
}

#[derive(Clone, Copy, Debug)]
pub struct RuntimeLimits {
    pub max_inflight_records: usize,
    pub max_inflight_bytes: usize,
    pub max_inflight_per_partition: usize,
}

#[derive(Debug)]
pub enum OutputPlan {
    Format {
        payload_format: Option<CompiledFormat>,
        format: CompiledFormat,
    },
    Envelope(EnvelopePayload),
}

#[derive(Debug)]
pub struct RuntimeConfig {
    pub topic: String,
    pub partitions: Option<Vec<i32>>,
    pub start: StartPosition,
    pub end: Option<EndPosition>,
    pub count_limit: Option<u64>,
    pub count_per_partition: Option<u64>,
    pub exit_at_end: bool,
    pub consumers: usize,
    pub range_sharding: bool,
    pub unordered: bool,
    pub threads: WorkerThreads,
    pub limits: RuntimeLimits,
    pub transform: TransformPlan,
    pub output: OutputPlan,
    pub timestamp_format: TimestampFormat,
    pub errors: ErrorPolicies,
    pub kafka_error: KafkaErrorPolicy,
    pub kafka_properties: BTreeMap<String, String>,
    pub unbuffered: bool,
    pub stats: bool,
    pub stats_interval: Option<Duration>,
    pub quiet: bool,
    pub check: bool,
}

impl RuntimeConfig {
    pub fn needs_worker(&self) -> bool {
        self.transform.capabilities.needs_worker || self.output.embeds_json()
    }

    pub fn requirements(&self) -> OutputRequirements {
        let mut requirements = self.output.requirements();
        let meta = self.transform.capabilities.metadata;
        requirements.key |= meta.needs_key();
        requirements.headers |= meta.needs_headers();
        requirements.timestamp |= meta.needs_timestamp();
        requirements
    }
}

impl OutputPlan {
    pub fn requirements(&self) -> OutputRequirements {
        match self {
            Self::Format {
                payload_format,
                format,
            } => {
                let mut requirements = format.requirements();
                if let Some(payload_format) = payload_format {
                    let payload_requirements = payload_format.requirements();
                    requirements.key |= payload_requirements.key;
                    requirements.headers |= payload_requirements.headers;
                    requirements.timestamp |= payload_requirements.timestamp;
                }
                requirements
            }
            Self::Envelope(_) => OutputRequirements {
                key: true,
                headers: true,
                timestamp: true,
            },
        }
    }

    pub fn embeds_json(&self) -> bool {
        matches!(self, Self::Envelope(EnvelopePayload::Json))
    }
}

impl RawCli {
    pub fn resolve(self) -> Result<RuntimeConfig, String> {
        if self.topic.is_empty() {
            return Err("topic must not be empty".to_owned());
        }
        let partitions = if self.partitions.is_empty() {
            None
        } else {
            Some(parse_partitions(&self.partitions)?)
        };
        if self.count == Some(0) {
            return Err("count must be positive".to_owned());
        }
        if self.count_per_partition == Some(0) {
            return Err("per-partition count must be positive".to_owned());
        }
        if self.consumers == 0 {
            return Err("consumer count must be at least 1".to_owned());
        }
        if self.consumers > MAX_CONSUMERS {
            return Err(format!("consumer count must not exceed {MAX_CONSUMERS}"));
        }
        if self.max_inflight_records == 0
            || self.max_inflight_bytes == 0
            || self.max_inflight_per_partition == 0
        {
            return Err("in-flight limits must be positive".to_owned());
        }
        if self.max_inflight_per_partition > self.max_inflight_records {
            return Err(
                "per-partition in-flight record limit cannot exceed the global limit".to_owned(),
            );
        }

        let (start, explicit_end) = resolve_offsets(&self.offsets, self.end_offset)?;
        if self.follow && explicit_end.is_some() {
            return Err("--follow cannot be combined with an end boundary".to_owned());
        }
        let end = match explicit_end {
            Some(end) => Some(end),
            None if self.follow || self.exit_at_end => None,
            None => Some(EndPosition::Snapshot),
        };

        if self.range_sharding {
            if !self.unordered {
                return Err("--range-sharding requires --unordered".to_owned());
            }
            if end.is_none() {
                return Err("--range-sharding requires a fixed end boundary, not -e".to_owned());
            }
            if self.count_per_partition.is_some() {
                return Err(
                    "--range-sharding cannot be combined with --count-per-partition".to_owned(),
                );
            }
        }

        let envelope_payload = self.envelope_payload;
        if envelope_payload == EnvelopePayload::Json
            && self.on_invalid_json == Some(RawInvalidJsonPolicy::Pass)
        {
            return Err(
                "--envelope-payload json cannot be combined with --on-invalid-json pass".to_owned(),
            );
        }
        let force_json_validation = self.validate_json || envelope_payload == EnvelopePayload::Json;
        let invalid_json = match self.on_invalid_json.unwrap_or(RawInvalidJsonPolicy::Fail) {
            RawInvalidJsonPolicy::Fail => InvalidJsonPolicy::Fail,
            RawInvalidJsonPolicy::Drop => InvalidJsonPolicy::Drop,
            RawInvalidJsonPolicy::Tombstone => InvalidJsonPolicy::Tombstone,
            RawInvalidJsonPolicy::Pass => InvalidJsonPolicy::Pass,
        };
        let evaluation = match self.on_eval_error {
            RawEvaluationPolicy::Fail => EvaluationPolicy::Fail,
            RawEvaluationPolicy::Drop => EvaluationPolicy::Drop,
            RawEvaluationPolicy::Tombstone => EvaluationPolicy::Tombstone,
        };
        let variables = self
            .vars
            .map(|value| read_value("vars", value))
            .transpose()?;
        let metadata_gates = self
            .meta_if
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                RawPredicate {
                    value,
                    flag: "meta-if",
                    trigger: false,
                    ordinal: index + 1,
                }
                .resolve()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let drops = self
            .predicates
            .drops
            .into_iter()
            .map(RawPredicate::resolve)
            .collect::<Result<Vec<_>, _>>()?;
        let tombstones = self
            .predicates
            .tombstones
            .into_iter()
            .map(RawPredicate::resolve)
            .collect::<Result<Vec<_>, _>>()?;
        let projection = self
            .project
            .map(|value| read_value("project", value))
            .transpose()?;
        let transform = build_plan(
            &metadata_gates,
            &drops,
            &tombstones,
            self.drop_tombstones,
            projection.as_ref(),
            variables.as_ref(),
            force_json_validation,
        )?;
        let output = if self.json_envelope {
            OutputPlan::Envelope(envelope_payload)
        } else {
            OutputPlan::Format {
                payload_format: self
                    .payload_format
                    .as_deref()
                    .map(CompiledFormat::compile)
                    .transpose()
                    .map_err(|error| format!("invalid --payload-format: {error}"))?,
                format: CompiledFormat::compile(&self.format).map_err(|error| error.to_string())?,
            }
        };

        let mut kafka_properties = if let Some(path) = &self.config {
            parse_config_file(path)?
        } else {
            BTreeMap::new()
        };
        for property in &self.properties {
            let (key, value) = parse_property(property)?;
            kafka_properties.insert(key.to_owned(), value.to_owned());
        }
        for key in [
            "auto.offset.reset",
            "enable.auto.commit",
            "enable.auto.offset.store",
            "enable.partition.eof",
        ] {
            if kafka_properties.contains_key(key) {
                return Err(format!("Kafka property {key:?} is managed by jkq"));
            }
        }
        if kafka_properties.contains_key("fetch.message.max.bytes")
            && kafka_properties.contains_key("max.partition.fetch.bytes")
        {
            return Err("use only one of Kafka properties fetch.message.max.bytes and its alias max.partition.fetch.bytes".to_owned());
        }
        if let Some(brokers) = kafka_properties.remove("metadata.broker.list")
            && self.brokers.is_none()
            && kafka_properties
                .insert("bootstrap.servers".to_owned(), brokers)
                .is_some()
        {
            return Err("use only one of Kafka properties bootstrap.servers and its alias metadata.broker.list, or override both with -b".to_owned());
        }
        if let Some(brokers) = &self.brokers {
            kafka_properties.insert("bootstrap.servers".to_owned(), brokers.clone());
        }
        let broker_value = kafka_properties
            .get("bootstrap.servers")
            .ok_or_else(|| "brokers are required through -b or bootstrap.servers".to_owned())?;
        if broker_value.split(',').map(str::trim).any(str::is_empty) {
            return Err("broker list contains an empty entry".to_owned());
        }

        Ok(RuntimeConfig {
            topic: self.topic,
            partitions,
            start,
            exit_at_end: self.exit_at_end || end.is_some(),
            end,
            count_limit: self.count,
            count_per_partition: self.count_per_partition,
            consumers: self.consumers,
            range_sharding: self.range_sharding,
            unordered: self.unordered,
            threads: self.threads,
            limits: RuntimeLimits {
                max_inflight_records: self.max_inflight_records,
                max_inflight_bytes: self.max_inflight_bytes,
                max_inflight_per_partition: self.max_inflight_per_partition,
            },
            transform,
            output,
            timestamp_format: match self.timestamp_format {
                RawTimestampFormat::Ms => TimestampFormat::Milliseconds,
                RawTimestampFormat::Iso8601 => TimestampFormat::Iso8601,
            },
            errors: ErrorPolicies {
                invalid_json,
                evaluation,
            },
            kafka_error: self.on_kafka_error,
            kafka_properties,
            unbuffered: self.unbuffered,
            stats: self.stats || self.stats_interval.is_some(),
            stats_interval: self.stats_interval,
            quiet: self.quiet,
            check: self.check,
        })
    }
}

fn parse_partitions(values: &[String]) -> Result<Vec<i32>, String> {
    let mut partitions = Vec::new();
    let mut seen = BTreeSet::new();
    for value in values {
        for selection in value.split(',').map(str::trim) {
            if selection.is_empty() {
                return Err("partition selection contains an empty entry".to_owned());
            }
            let (start, end) = if selection.starts_with('-') {
                let partition = parse_partition(selection)?;
                (partition, partition)
            } else if let Some((start, end)) = selection.split_once('-') {
                let start = parse_partition(start)?;
                let end = parse_partition(end)?;
                if start > end {
                    return Err(format!(
                        "partition range {selection:?} must be in ascending order"
                    ));
                }
                (start, end)
            } else {
                let partition = parse_partition(selection)?;
                (partition, partition)
            };
            let count = usize::try_from(i64::from(end) - i64::from(start) + 1)
                .map_err(|_| "partition range is too large for this platform".to_owned())?;
            if partitions
                .len()
                .checked_add(count)
                .is_none_or(|total| total > MAX_ASSIGNED_PARTITIONS)
            {
                return Err(format!(
                    "partition selection expands beyond the {MAX_ASSIGNED_PARTITIONS} partition limit"
                ));
            }
            for partition in start..=end {
                if !seen.insert(partition) {
                    return Err(format!("duplicate partition selection {partition}"));
                }
                partitions.push(partition);
            }
        }
    }
    Ok(partitions)
}

fn parse_partition(value: &str) -> Result<i32, String> {
    let partition = value
        .parse::<i32>()
        .map_err(|_| format!("partition {value:?} must be a non-negative integer"))?;
    if partition < 0 {
        Err(format!(
            "partition must be non-negative, received {partition}"
        ))
    } else {
        Ok(partition)
    }
}

fn resolve_offsets(
    offsets: &[String],
    end_offset: Option<i64>,
) -> Result<(StartPosition, Option<EndPosition>), String> {
    if end_offset.is_some_and(|offset| offset < 0) {
        return Err("end offset must be non-negative".to_owned());
    }
    let mut start = None;
    let mut end = end_offset.map(EndPosition::ExclusiveOffset);
    for raw in offsets {
        if let Some(value) = raw.strip_prefix("e@") {
            if end.is_some() {
                return Err("only one end boundary may be specified".to_owned());
            }
            end = Some(EndPosition::TimestampMillis(parse_timestamp_millis(
                value,
                "end timestamp",
            )?));
            continue;
        }
        if start.is_some() {
            return Err("only one start position may be specified".to_owned());
        }
        start = Some(if raw == "beginning" {
            StartPosition::Beginning
        } else if raw == "end" {
            StartPosition::End
        } else if let Some(value) = raw.strip_prefix("s@") {
            StartPosition::TimestampMillis(parse_timestamp_millis(value, "start timestamp")?)
        } else {
            let value =
                i64::from_str(raw).map_err(|_| format!("unsupported offset position {raw:?}"))?;
            if value < 0 {
                StartPosition::RelativeToEnd(value.unsigned_abs())
            } else {
                StartPosition::Absolute(value)
            }
        });
    }
    Ok((start.unwrap_or(StartPosition::Beginning), end))
}

fn parse_timestamp_millis(value: &str, label: &str) -> Result<i64, String> {
    if let Some(relative) = value.strip_prefix('-') {
        let duration = parse_duration(relative).map_err(|_| {
            format!(
                "{label} must be Unix epoch milliseconds, RFC 3339/ISO 8601, or a relative duration (for example -1h or -5m)"
            )
        })?;
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock is before the Unix epoch".to_owned())?
            .as_millis();
        let delta_ms = duration.as_millis();
        let target = now_ms
            .checked_sub(delta_ms)
            .ok_or_else(|| format!("{label} precedes the Unix epoch"))?;
        return i64::try_from(target).map_err(|_| format!("{label} exceeds supported range"));
    }
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        return value
            .parse::<i64>()
            .map_err(|_| format!("{label} exceeds supported range"));
    }
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        let millis = parsed.timestamp_millis();
        if millis < 0 {
            return Err(format!("{label} must be non-negative"));
        }
        return Ok(millis);
    }
    Err(format!(
        "{label} must be Unix epoch milliseconds, RFC 3339/ISO 8601, or a relative duration (for example -1h or -5m)"
    ))
}

fn parse_duration(value: &str) -> Result<Duration, String> {
    let (number, multiplier) = if let Some(value) = value.strip_suffix("ms") {
        (value, 1_u64)
    } else if let Some(value) = value.strip_suffix('s') {
        (value, 1_000)
    } else if let Some(value) = value.strip_suffix('m') {
        (value, 60_000)
    } else if let Some(value) = value.strip_suffix('h') {
        (value, 3_600_000)
    } else if let Some(value) = value.strip_suffix('d') {
        (value, 86_400_000)
    } else {
        return Err("duration must end in ms, s, m, h, or d".to_owned());
    };
    let number = number
        .parse::<u64>()
        .map_err(|_| "duration must contain a positive integer".to_owned())?;
    let milliseconds = number
        .checked_mul(multiplier)
        .filter(|value| *value > 0)
        .ok_or_else(|| "duration must be positive and representable".to_owned())?;
    Ok(Duration::from_millis(milliseconds))
}

fn parse_property(value: &str) -> Result<(&str, &str), String> {
    let (key, value) = value
        .split_once('=')
        .ok_or_else(|| "property must use key=value syntax".to_owned())?;
    if key.trim().is_empty() {
        return Err("property key must not be empty".to_owned());
    }
    Ok((key.trim(), value))
}

fn parse_config_file(path: &PathBuf) -> Result<BTreeMap<String, String>, String> {
    let source = fs::read_to_string(path)
        .map_err(|error| format!("cannot read config {}: {error}", path.display()))?;
    parse_config(&source).map_err(|error| format!("config {}: {error}", path.display()))
}

fn parse_config(source: &str) -> Result<BTreeMap<String, String>, String> {
    let mut properties = BTreeMap::new();
    for (index, line) in source.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) =
            parse_property(line).map_err(|error| format!("line {}: {error}", index + 1))?;
        properties.insert(key.to_owned(), value.trim().to_owned());
    }
    Ok(properties)
}

fn parse_threads(value: &str) -> Result<WorkerThreads, String> {
    if value == "auto" {
        return Ok(WorkerThreads::Auto);
    }
    match value.parse::<usize>() {
        Ok(0) | Err(_) => Err("threads must be a positive integer or auto".to_owned()),
        Ok(threads) => Ok(WorkerThreads::Exact(threads)),
    }
}

fn parse_size(value: &str) -> Result<usize, String> {
    let (number, multiplier) = if let Some(value) = value.strip_suffix("GiB") {
        (value, 1024_u128.pow(3))
    } else if let Some(value) = value.strip_suffix("MiB") {
        (value, 1024_u128.pow(2))
    } else if let Some(value) = value.strip_suffix("KiB") {
        (value, 1024_u128)
    } else {
        (value, 1)
    };
    let bytes = number
        .parse::<u128>()
        .map_err(|_| "size must be an integer with optional KiB, MiB, or GiB suffix".to_owned())?
        .checked_mul(multiplier)
        .ok_or_else(|| "size is too large".to_owned())?;
    usize::try_from(bytes).map_err(|_| "size is too large for this platform".to_owned())
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn resolve(arguments: &[&str]) -> Result<RuntimeConfig, String> {
        RawCli::try_parse_from(arguments)
            .map_err(|error| error.to_string())?
            .resolve()
    }

    #[test]
    fn conflicting_partition_fetch_aliases_fail_before_connecting() {
        let error = resolve(&[
            "jkq",
            "-b",
            "unused",
            "-t",
            "events",
            "-X",
            "fetch.message.max.bytes=16384",
            "-X",
            "max.partition.fetch.bytes=32768",
        ])
        .unwrap_err();
        assert!(error.contains("use only one"), "{error}");
    }

    #[test]
    fn cli_resolves_documented_offsets_and_implied_end_exit() {
        let config = resolve(&[
            "jkq",
            "-b",
            "localhost",
            "-t",
            "events",
            "-p",
            "0",
            "-o",
            "s@10",
            "-o",
            "e@20",
        ])
        .unwrap();
        assert_eq!(config.start, StartPosition::TimestampMillis(10));
        assert_eq!(config.end, Some(EndPosition::TimestampMillis(20)));
        assert!(config.exit_at_end);
    }

    #[test]
    fn cli_reads_to_the_startup_end_unless_told_to_follow_or_exit_at_end() {
        let base = ["jkq", "-b", "localhost", "-t", "events"];
        for (extra, end, exit_at_end) in [
            (vec![], Some(EndPosition::Snapshot), true),
            (vec!["-o", "end"], Some(EndPosition::Snapshot), true),
            (vec!["-e"], None, true),
            (vec!["--follow"], None, false),
            (
                vec!["--end-offset", "5"],
                Some(EndPosition::ExclusiveOffset(5)),
                true,
            ),
        ] {
            let config = resolve(&[base.as_slice(), extra.as_slice()].concat()).unwrap();
            assert_eq!(config.end, end, "{extra:?}");
            assert_eq!(config.exit_at_end, exit_at_end, "{extra:?}");
        }
        for extra in [
            vec!["--follow", "-e"],
            vec!["--follow", "--end-offset", "5"],
            vec!["--follow", "-o", "e@1000"],
            vec!["--follow", "--range-sharding", "--unordered"],
        ] {
            assert!(
                resolve(&[base.as_slice(), extra.as_slice()].concat()).is_err(),
                "{extra:?}"
            );
        }
    }

    #[test]
    fn options_replaced_by_one_spelling_are_unknown() {
        for option in [
            "--defer-json",
            "--snapshot",
            "--drop-unless",
            "--drop-if-file",
            "--drop-unless-file",
            "--keep-if-file",
            "--tombstone-if-file",
            "--tombstone-unless-file",
            "--project-file",
            "--vars-file",
        ] {
            let error = RawCli::try_parse_from(["jkq", "-b", "x", "-t", "events", option, "true"])
                .unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "{option}"
            );
        }
    }

    #[test]
    fn cli_defaults_to_all_partitions() {
        let all = resolve(&["jkq", "-b", "localhost", "-t", "events"]).unwrap();
        assert_eq!(all.partitions, None);
        assert_eq!(all.consumers, 1);
    }

    #[test]
    fn threads_default_to_auto_and_reject_zero() {
        let base = ["jkq", "-b", "localhost", "-t", "events"];
        assert_eq!(resolve(&base).unwrap().threads, WorkerThreads::Auto);
        for (value, threads) in [
            ("auto", WorkerThreads::Auto),
            ("3", WorkerThreads::Exact(3)),
        ] {
            let config = resolve(&[base.as_slice(), &["--threads", value]].concat()).unwrap();
            assert_eq!(config.threads, threads);
        }
        for value in ["0", "-1", "many", ""] {
            assert!(
                resolve(&[base.as_slice(), &["--threads", value]].concat()).is_err(),
                "{value}"
            );
        }
        for option in ["-j", "--jobs"] {
            let error =
                RawCli::try_parse_from([base.as_slice(), &[option, "2"]].concat()).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument);
        }
    }

    #[test]
    fn cli_accepts_a_custom_consumer_count() {
        let config =
            resolve(&["jkq", "-b", "localhost", "-t", "events", "--consumers", "3"]).unwrap();
        assert_eq!(config.consumers, 3);
    }

    #[test]
    fn range_sharding_requires_unordered_fixed_bounds_and_no_partition_count() {
        let base = ["jkq", "-b", "x", "-t", "events", "--range-sharding"];
        for (extra, expected) in [
            (vec![], "requires --unordered"),
            (vec!["--unordered", "-e"], "fixed end boundary"),
            (
                vec!["--unordered", "--count-per-partition", "1"],
                "cannot be combined",
            ),
        ] {
            assert!(
                resolve(&[base.as_slice(), extra.as_slice()].concat())
                    .unwrap_err()
                    .contains(expected)
            );
        }
        for boundary in [vec![], vec!["--end-offset", "100"], vec!["-o", "e@1000"]] {
            let config = resolve(
                &[
                    base.as_slice(),
                    &["--unordered", "--consumers", "4"],
                    boundary.as_slice(),
                ]
                .concat(),
            )
            .unwrap();
            assert!(config.range_sharding);
            assert!(config.exit_at_end);
        }
        assert!(
            !resolve(&[
                "jkq",
                "-b",
                "x",
                "-t",
                "events",
                "--unordered",
                "--consumers",
                "4"
            ])
            .unwrap()
            .range_sharding
        );
    }

    #[test]
    fn dropping_tombstones_keeps_the_identity_path() {
        let config = resolve(&[
            "jkq",
            "-b",
            "localhost",
            "-t",
            "events",
            "--drop-tombstones",
        ])
        .unwrap();
        assert!(config.transform.drop_tombstones);
        assert!(!config.transform.capabilities.needs_worker);
    }

    #[test]
    fn cli_expands_partition_lists_and_ranges() {
        let config = resolve(&[
            "jkq",
            "-b",
            "localhost",
            "-t",
            "events",
            "-p",
            "0,2,4-6",
            "-p",
            "8",
        ])
        .unwrap();
        assert_eq!(config.partitions.as_deref(), Some(&[0, 2, 4, 5, 6, 8][..]));

        for selection in ["2-1", "0,,1", "0-2,2", "0-100000"] {
            let error =
                resolve(&["jkq", "-b", "localhost", "-t", "events", "-p", selection]).unwrap_err();
            assert!(error.contains("partition"), "{selection}: {error}");
        }
    }

    #[test]
    fn cli_rejects_invalid_combinations_and_zero_limits() {
        for arguments in [
            vec!["jkq", "-b", "x", "-t", "t", "-p", "0", "-p", "0"],
            vec!["jkq", "-b", "x", "-t", "t", "-p", "-1"],
            vec!["jkq", "-b", "x", "-t", "t", "-p", "0", "-c", "0"],
            vec!["jkq", "-b", "x", "-t", "t", "--consumers", "0"],
            vec!["jkq", "-b", "x", "-t", "t", "--consumers", "129"],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--count-per-partition",
                "0",
            ],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "-c",
                "1",
                "--count-per-partition",
                "1",
            ],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--follow",
                "--end-offset",
                "1",
            ],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--max-inflight-bytes",
                "0",
            ],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--vars",
                "@/nonexistent/jkq-vars.json",
            ],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--envelope-payload",
                "json",
            ],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "-J",
                "--envelope-payload",
                "json",
                "--on-invalid-json",
                "pass",
            ],
            vec!["jkq", "-b", "x", "-t", "t", "-J", "--payload-format", "%s"],
            vec!["jkq", "-b", "x", "-t", "t", "-p", "0", "-f", "%z"],
            vec![
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--payload-format",
                "%z",
            ],
        ] {
            assert!(resolve(&arguments).is_err(), "{arguments:?}");
        }
    }

    #[test]
    fn dedicated_brokers_override_properties_and_later_properties_win() {
        let config = resolve(&[
            "jkq",
            "-t",
            "events",
            "-p",
            "0",
            "-X",
            "bootstrap.servers=old",
            "-X",
            "metadata.broker.list=also-old",
            "-X",
            "a=1",
            "-X",
            "a=2",
            "-X",
            "secret= padded ",
            "-b",
            "new",
        ])
        .unwrap();
        assert_eq!(config.kafka_properties["bootstrap.servers"], "new");
        assert!(!config.kafka_properties.contains_key("metadata.broker.list"));
        assert_eq!(config.kafka_properties["a"], "2");
        assert_eq!(config.kafka_properties["secret"], " padded ");
    }

    #[test]
    fn broker_alias_is_resolved_before_native_configuration() {
        let config = resolve(&[
            "jkq",
            "-t",
            "events",
            "-X",
            "metadata.broker.list=broker:9092",
        ])
        .unwrap();
        assert_eq!(config.kafka_properties["bootstrap.servers"], "broker:9092");
        assert!(!config.kafka_properties.contains_key("metadata.broker.list"));
        let error = resolve(&[
            "jkq",
            "-t",
            "events",
            "-X",
            "metadata.broker.list=first:9092",
            "-X",
            "bootstrap.servers=second:9092",
        ])
        .unwrap_err();
        assert!(error.contains("use only one"), "{error}");
    }

    #[test]
    fn ssl_authentication_properties_are_passed_through() {
        let config = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-p",
            "0",
            "-X",
            "security.protocol=SSL",
            "-X",
            "ssl.ca.location=/certs/ca.pem",
            "-X",
            "ssl.certificate.location=/certs/client.pem",
            "-X",
            "ssl.key.location=/certs/client.key",
        ])
        .unwrap();

        assert_eq!(config.kafka_properties["security.protocol"], "SSL");
        assert_eq!(config.kafka_properties["ssl.ca.location"], "/certs/ca.pem");
        assert_eq!(
            config.kafka_properties["ssl.certificate.location"],
            "/certs/client.pem"
        );
        assert_eq!(
            config.kafka_properties["ssl.key.location"],
            "/certs/client.key"
        );
    }

    #[test]
    fn mixed_predicate_compile_errors_identify_the_option_occurrence() {
        for (if_flag, unless_flag, category) in [
            ("--drop-if", "--keep-if", "--keep-if #2"),
            (
                "--tombstone-if",
                "--tombstone-unless",
                "--tombstone-unless #2",
            ),
        ] {
            let error = resolve(&[
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                unless_flag,
                "true",
                if_flag,
                "false",
                unless_flag,
                "(",
            ])
            .unwrap_err();
            assert!(error.starts_with(&format!("{category} JSONata compile error")));
        }
    }

    #[test]
    fn metadata_fields_are_checked_in_every_expression_but_dynamic_demand_is_not_guessed() {
        for flag in [
            "--meta-if",
            "--keep-if",
            "--drop-if",
            "--tombstone-if",
            "--tombstone-unless",
            "--project",
        ] {
            let error = resolve(&["jkq", "-b", "x", "-t", "t", flag, "$meta.kye"]).unwrap_err();
            assert!(
                error.contains(flag) && error.contains("unknown $meta field \"kye\""),
                "{error}"
            );
            for expression in [
                "$meta.key = 'u'",
                "($meta := {'kye':true}; $meta.kye)",
                "$lookup($meta, $vars.field)",
            ] {
                resolve(&[
                    "jkq",
                    "-b",
                    "x",
                    "-t",
                    "t",
                    flag,
                    expression,
                    "--vars",
                    r#"{"field":"kye"}"#,
                ])
                .unwrap();
            }
        }
    }

    #[test]
    fn metadata_gates_reject_payload_reads_before_connecting() {
        for expression in [
            "status = 'active'",
            "$meta.key = 'u' and status = 'x'",
            "$",
            "$$",
            "$eval('true')",
        ] {
            let error =
                resolve(&["jkq", "-b", "x", "-t", "t", "--meta-if", expression]).unwrap_err();
            assert!(
                error.contains("--meta-if #1") && error.contains("move payload parts to --keep-if"),
                "{error}"
            );
        }
        let config = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "--meta-if",
            "$meta.partition = 0 and $vars.enabled",
            "--vars",
            r#"{"enabled":true}"#,
        ])
        .unwrap();
        assert!(config.needs_worker());
        assert!(!config.transform.needs_json);
    }

    #[test]
    fn metadata_gates_separate_workers_json_and_metadata_requirements() {
        let identity =
            resolve(&["jkq", "-b", "x", "-t", "t", "--on-invalid-json", "fail"]).unwrap();
        assert!(!identity.needs_worker());
        let metadata = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "--meta-if",
            "$meta.offset >= '0'",
        ])
        .unwrap();
        assert!(!metadata.transform.needs_json);
        assert!(metadata.needs_worker());
        assert_eq!(
            metadata.requirements(),
            OutputRequirements {
                key: false,
                headers: false,
                timestamp: false
            }
        );
        let key_only = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "--meta-if",
            "$meta.key = 'user-42'",
        ])
        .unwrap();
        assert_eq!(
            key_only.requirements(),
            OutputRequirements {
                key: true,
                headers: false,
                timestamp: false
            }
        );
        let whole_meta = resolve(&["jkq", "-b", "x", "-t", "t", "--project", "$meta"]).unwrap();
        assert_eq!(
            whole_meta.requirements(),
            OutputRequirements {
                key: true,
                headers: true,
                timestamp: true
            }
        );
        assert_eq!(
            metadata.output.requirements(),
            OutputRequirements {
                key: false,
                headers: false,
                timestamp: false
            }
        );
        let payload = resolve(&["jkq", "-b", "x", "-t", "t", "--project", "metadata.id"]).unwrap();
        assert!(payload.transform.capabilities.metadata.is_empty());
        let value = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-J",
            "--envelope-payload",
            "json",
        ])
        .unwrap();
        assert!(value.needs_worker());
        assert!(value.transform.needs_json);
    }

    #[test]
    fn invalid_json_policy_does_not_force_validation_on_the_identity_path() {
        let default = resolve(&["jkq", "-b", "x", "-t", "t", "-p", "0"]).unwrap();
        assert!(!default.transform.capabilities.needs_worker);

        for policy in ["fail", "drop", "tombstone", "pass"] {
            let explicit = resolve(&[
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-p",
                "0",
                "--on-invalid-json",
                policy,
            ])
            .unwrap();
            assert!(!explicit.needs_worker(), "{policy}");
        }
    }

    #[test]
    fn timestamp_format_requires_an_envelope_and_known_representation() {
        let default = resolve(&["jkq", "-b", "x", "-t", "t", "-J"]).unwrap();
        assert_eq!(default.timestamp_format, TimestampFormat::Milliseconds);
        let iso = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-J",
            "--timestamp-format",
            "iso8601",
        ])
        .unwrap();
        assert_eq!(iso.timestamp_format, TimestampFormat::Iso8601);
        let ms = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-J",
            "--timestamp-format",
            "ms",
        ])
        .unwrap();
        assert_eq!(ms.timestamp_format, TimestampFormat::Milliseconds);
        assert_eq!(iso.requirements(), default.requirements());
        assert_eq!(iso.needs_worker(), default.needs_worker());
        for extra in [
            vec!["--timestamp-format", "iso8601"],
            vec!["--timestamp-format", "ms"],
            vec!["-J", "--timestamp-format", "unknown"],
            vec!["-J", "--timestamp-format"],
            vec!["-J", "--timestamp-format", "iso8601", "-f", "%T"],
        ] {
            let mut arguments = vec!["jkq", "-b", "x", "-t", "t"];
            arguments.extend(extra);
            assert!(resolve(&arguments).is_err(), "{arguments:?}");
        }
    }

    #[test]
    fn json_envelope_payload_forces_validation_without_changing_the_default() {
        let default = resolve(&["jkq", "-b", "x", "-t", "t", "-p", "0", "-J"]).unwrap();
        assert!(!default.transform.capabilities.needs_worker);
        assert!(matches!(
            default.output,
            OutputPlan::Envelope(EnvelopePayload::String)
        ));

        let value = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-p",
            "0",
            "-J",
            "--envelope-payload",
            "json",
        ])
        .unwrap();
        assert!(value.transform.capabilities.needs_worker);
        assert!(matches!(
            value.output,
            OutputPlan::Envelope(EnvelopePayload::Json)
        ));
        assert!(
            resolve(&[
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "-J",
                "--envelope-payload",
                "value"
            ])
            .is_err()
        );
    }

    #[test]
    fn payload_format_adds_its_metadata_requirements_without_json_parsing() {
        let config = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "--payload-format",
            "%T:%h:%s",
            "-f",
            "%K:%k:%S:%s",
        ])
        .unwrap();

        assert!(!config.transform.capabilities.needs_worker);
        assert_eq!(
            config.output.requirements(),
            OutputRequirements {
                key: true,
                headers: true,
                timestamp: true,
            }
        );
    }

    #[test]
    fn cli_validates_jsonata_and_strict_variables_before_connecting() {
        let identity = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-p",
            "0",
            "--vars",
            r#"{"unused":true}"#,
        ])
        .unwrap();
        assert!(!identity.transform.capabilities.needs_worker);

        let config = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-p",
            "0",
            "--vars",
            r#"{"allowed":["open","pending"],"cutoff":10}"#,
            "--drop-if",
            "$not(status in $vars.allowed)",
            "--project",
            r#"{"tier": amount >= $vars.cutoff ? "large" : "small", "value": a ?? b ?? 0}"#,
            "--check",
        ])
        .unwrap();
        assert!(config.check);
        assert!(config.transform.capabilities.needs_worker);

        let error = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-p",
            "0",
            "--vars",
            "{value: record}",
        ])
        .unwrap_err();
        assert!(error.contains("$vars input must be a valid JSON object"));
    }

    #[test]
    fn vars_at_path_uses_the_existing_variable_plan() {
        let path = std::env::temp_dir().join(format!("jkq-vars-{}.json", std::process::id()));
        let path_text = path.to_string_lossy().into_owned();
        let source = r#"{"tenant":"acme","cutoff":10}"#;

        fs::write(&path, source).unwrap();
        let valid = resolve(&[
            "jkq",
            "-b",
            "x",
            "-t",
            "t",
            "-p",
            "0",
            "--vars",
            &format!("@{path_text}"),
            "--project",
            "$vars",
            "--check",
        ]);
        for (source, message) in [
            ("{broken", "a valid JSON object"),
            ("[]", "a JSON object"),
            ("null", "a JSON object"),
        ] {
            fs::write(&path, source).unwrap();
            let error = resolve(&[
                "jkq",
                "-b",
                "x",
                "-t",
                "t",
                "--vars",
                &format!("@{path_text}"),
                "--check",
            ])
            .unwrap_err();
            assert!(
                error.contains(&format!("--vars @{path_text}")) && error.contains(message),
                "{error}"
            );
        }
        fs::remove_file(path).unwrap();

        let config = valid.unwrap();
        let mut bytes = Vec::new();
        config
            .transform
            .projection
            .as_ref()
            .unwrap()
            .evaluate(b"null")
            .unwrap()
            .single()
            .unwrap()
            .unwrap()
            .write_compact(&mut bytes)
            .unwrap();
        assert_eq!(bytes, source.as_bytes());
    }

    #[test]
    fn kafka_record_errors_fail_by_default_or_are_skipped() {
        let base = ["jkq", "-b", "x", "-t", "t"];
        assert_eq!(resolve(&base).unwrap().kafka_error, KafkaErrorPolicy::Fail);
        let skip = resolve(&[base.as_slice(), &["--on-kafka-error", "skip"]].concat()).unwrap();
        assert_eq!(skip.kafka_error, KafkaErrorPolicy::Skip);
        assert!(resolve(&[base.as_slice(), &["--on-kafka-error", "continue"]].concat()).is_err());
    }

    #[test]
    fn runtime_owned_kafka_properties_are_rejected() {
        for property in [
            "auto.offset.reset=latest",
            "enable.auto.commit=true",
            "enable.auto.offset.store=true",
            "enable.partition.eof=false",
        ] {
            let error =
                resolve(&["jkq", "-b", "x", "-t", "t", "-p", "0", "-X", property]).unwrap_err();
            assert!(error.contains("managed by jkq"), "{property}: {error}");
        }
    }

    #[test]
    fn property_errors_keep_line_context_without_echoing_contents() {
        let malformed = "sasl.password do-not-print";
        let error = parse_config(&format!("a=1\n{malformed}\n")).unwrap_err();
        assert!(error.contains("line 2"));
        assert!(!error.contains("do-not-print"));
        let error = resolve(&["jkq", "-b", "x", "-t", "t", "-X", malformed]).unwrap_err();
        assert!(error.contains("key=value"));
        assert!(!error.contains("do-not-print"));
    }

    #[test]
    fn sizes_and_durations_are_checked_without_dependencies() {
        assert_eq!(parse_size("2MiB").unwrap(), 2 * 1024 * 1024);
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7_200));
        assert_eq!(parse_duration("1d").unwrap(), Duration::from_secs(86_400));
        assert!(parse_size("1MB").is_err());
        assert!(parse_duration("0ms").is_err());
    }

    #[test]
    fn statistics_are_opt_in_and_an_interval_enables_the_final_report() {
        let default = resolve(&["jkq", "-b", "x", "-t", "t"]).unwrap();
        assert!(!default.stats);
        assert_eq!(default.stats_interval, None);

        let periodic = resolve(&["jkq", "-b", "x", "-t", "t", "--stats-interval", "5m"]).unwrap();
        assert!(periodic.stats);
        assert_eq!(periodic.stats_interval, Some(Duration::from_secs(300)));
    }

    #[test]
    fn help_groups_options_and_states_pipeline_and_exit_codes() {
        let short = RawCli::command().render_help().to_string();
        let long = RawCli::command().render_long_help().to_string();
        assert!(short.contains("Usage: jkq -b BROKERS -t TOPIC [OPTIONS]"));
        let mut position = 0;
        for heading in [
            "Source and range:",
            "Selection and actions (JSONata; predicates must return true or false):",
            "Output:",
            "Errors (per record):",
            "Runtime:",
            "Kafka configuration:",
        ] {
            let found = short[position..]
                .find(heading)
                .unwrap_or_else(|| panic!("{heading} missing or out of order:\n{short}"));
            position += found + heading.len();
        }
        for line in [
            "-p, --partition <SET>",
            "--follow ",
            "--meta-if <EXPR>",
            "--validate-json",
            "--keep-if <EXPR>",
            "--tombstone-unless <EXPR>",
            "--project <EXPR>",
            "--vars <OBJECT|@PATH>",
            "--envelope-payload <string|json>",
            "--timestamp-format <ms|iso8601>",
            "--on-kafka-error <fail|skip>",
            "--threads <N>",
            "[default: auto]",
            "-h, --help",
            "-V, --version",
            "Pipeline: --meta-if → tombstones → JSON validation → keep/drop → tombstone-if/-unless → project → output",
            "Exit: 0 done, 1 runtime error, 2 usage/config/compile error, 130/143 signal",
        ] {
            assert!(short.contains(line), "{line}:\n{short}");
        }
        for absent in [
            "--defer-json",
            "--snapshot",
            "--drop-unless",
            "-file",
            "--jobs",
            "string|value",
            "continue",
        ] {
            assert!(!long.contains(absent), "{absent}:\n{long}");
        }
        for section in [
            "end captured at startup",
            "Pipeline: --meta-if → tombstones → JSON validation → keep/drop → tombstone-if/-unless → project → output\n",
            "Offsets (-o):",
            "Format placeholders",
            "Examples:",
            "--follow",
        ] {
            assert!(long.contains(section), "{section}:\n{long}");
        }
    }

    #[test]
    fn at_path_expressions_and_compile_locations_resolve_in_order() {
        let dir = std::env::temp_dir().join(format!("jkq-expr-files-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let drop_file = dir.join("drop.jsonata");
        let keep_file = dir.join("keep.jsonata");
        let proj_file = dir.join("proj.jsonata");
        let bad_file = dir.join("bad.jsonata");
        let invalid_utf8 = dir.join("invalid.jsonata");
        fs::write(&drop_file, "disabled = true").unwrap();
        fs::write(&keep_file, "$meta.key = 'k1'").unwrap();
        fs::write(&proj_file, "{\"id\": id}").unwrap();
        fs::write(&bad_file, "id\n+ [").unwrap();
        fs::write(&invalid_utf8, b"\xff").unwrap();
        let at = |path: &PathBuf| format!("@{}", path.display());
        let base = ["jkq", "-b", "localhost", "-t", "events"];

        let config = resolve(
            &[
                base.as_slice(),
                &[
                    "--meta-if",
                    &at(&keep_file),
                    "--keep-if",
                    &at(&keep_file),
                    "--drop-if",
                    &at(&drop_file),
                    "--keep-if",
                    "status = 'ok'",
                    "--project",
                    &at(&proj_file),
                ],
            ]
            .concat(),
        )
        .unwrap();
        let compile_error =
            resolve(&[base.as_slice(), &["--keep-if", &at(&bad_file)]].concat()).unwrap_err();
        let utf8_error =
            resolve(&[base.as_slice(), &["--project", &at(&invalid_utf8)]].concat()).unwrap_err();
        let missing = dir.join("missing.jsonata");
        let missing_error =
            resolve(&[base.as_slice(), &["--drop-if", &at(&missing)]].concat()).unwrap_err();
        fs::remove_dir_all(&dir).unwrap();

        assert_eq!(
            config.transform.metadata_gates[0].origin,
            format!("--meta-if {} #1", at(&keep_file))
        );
        assert_eq!(config.transform.drops.len(), 3);
        assert!(!config.transform.drops[0].trigger);
        assert_eq!(
            config.transform.drops[0].origin,
            format!("--keep-if {} #1", at(&keep_file))
        );
        assert!(config.transform.drops[1].trigger);
        assert_eq!(
            config.transform.drops[1].origin,
            format!("--drop-if {} #1", at(&drop_file))
        );
        assert!(!config.transform.drops[2].trigger);
        assert_eq!(config.transform.drops[2].origin, "--keep-if #2");
        assert!(config.transform.projection.is_some());
        assert_eq!(
            config.transform.projection_origin,
            format!("--project {}", at(&proj_file))
        );
        assert!(
            compile_error.starts_with(&format!(
                "--keep-if {} #1 JSONata compile error at 2:",
                at(&bad_file)
            )),
            "{compile_error}"
        );
        for (error, path) in [(utf8_error, &invalid_utf8), (missing_error, &missing)] {
            assert!(
                error.starts_with("cannot read --") && error.contains(&at(path)),
                "{error}"
            );
        }

        let err = resolve(&[base.as_slice(), &["--project", "id\n+ ["]].concat()).unwrap_err();
        assert!(
            err.starts_with("--project JSONata compile error at 2:"),
            "{err}"
        );
    }

    #[test]
    fn timestamp_boundaries_accept_iso8601_and_relative_durations() {
        let iso = resolve(&[
            "jkq",
            "-b",
            "localhost",
            "-t",
            "events",
            "-o",
            "s@2026-01-02T03:04:05Z",
            "-o",
            "e@2026-01-02T04:04:05+01:00",
        ])
        .unwrap();
        assert_eq!(iso.start, StartPosition::TimestampMillis(1767323045000));
        assert_eq!(iso.end, Some(EndPosition::TimestampMillis(1767323045000)));

        let rel = resolve(&[
            "jkq",
            "-b",
            "localhost",
            "-t",
            "events",
            "-o",
            "s@-1h",
            "-o",
            "e@-5m",
        ])
        .unwrap();
        let (StartPosition::TimestampMillis(start), Some(EndPosition::TimestampMillis(end))) =
            (rel.start, rel.end)
        else {
            panic!("expected resolved timestamps");
        };
        assert!(end > start);
        let diff = end - start;
        assert!((54 * 60 * 1000..=56 * 60 * 1000).contains(&diff), "{diff}");

        for bad in ["s@-1", "s@bad", "s@1969-12-31T23:59:59Z", "e@-0s"] {
            assert!(
                resolve(&["jkq", "-b", "localhost", "-t", "events", "-o", bad]).is_err(),
                "{bad}"
            );
        }
    }
}
