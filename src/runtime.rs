use std::{
    fmt,
    io::{self, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, bounded};
use signal_hook::{
    SigId,
    consts::{SIGINT, SIGTERM},
    low_level,
};

use crate::{
    cli::{OutputPlan, RuntimeConfig, WorkerThreads},
    kafka::{KafkaInput, MAX_REUSABLE_PAYLOAD_CAPACITY, OwnedRecord, PayloadBuffers, PollEvent},
    output::{self, EmittedAction, Header, OutputRecord, Payload, Timestamp},
    transform::jsonata::{self, Action, ExecutionIssue, PassPayload, TransformError},
};

mod state;

use state::{Admission, Orderer, Release, SharedAdmission};

const CONTROL_POLL: Duration = Duration::from_millis(10);
const BATCH_RECORDS: usize = 64;
const BATCH_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub enum PipelineError {
    Runtime(String),
    Output(io::Error),
}

enum RecordedFailure {
    Startup(String),
    Runtime(String),
    Output(io::ErrorKind, String),
}

impl RecordedFailure {
    fn from_error(error: &PipelineError) -> Self {
        match error {
            PipelineError::Runtime(message) => Self::Runtime(message.clone()),
            PipelineError::Output(error) => Self::Output(error.kind(), error.to_string()),
        }
    }

    fn into_error(self) -> PipelineError {
        match self {
            Self::Startup(message) | Self::Runtime(message) => PipelineError::Runtime(message),
            Self::Output(kind, message) => PipelineError::Output(io::Error::new(kind, message)),
        }
    }
}

fn record_failure(first: &OnceLock<RecordedFailure>, error: &PipelineError) {
    let _ = first.set(RecordedFailure::from_error(error));
}

impl fmt::Display for PipelineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Runtime(message) => formatter.write_str(message),
            Self::Output(error) => write!(formatter, "output error: {error}"),
        }
    }
}

// The lifecycle gate holds this startup sentinel, zero after handoff, or a signal.
const SIGNAL_STARTUP: usize = usize::MAX;

pub struct SignalControl {
    shutdown: Arc<AtomicBool>,
    received: Arc<AtomicUsize>,
    registrations: Vec<SigId>,
}

impl SignalControl {
    fn new() -> Self {
        Self {
            shutdown: Arc::new(AtomicBool::new(false)),
            received: Arc::new(AtomicUsize::new(SIGNAL_STARTUP)),
            registrations: Vec::new(),
        }
    }

    pub fn install() -> Result<Self, String> {
        let mut control = Self::new();
        for (signal, status) in [(SIGINT, 130), (SIGTERM, 143)] {
            let shutdown = Arc::clone(&control.shutdown);
            let received = Arc::clone(&control.received);
            let value = usize::try_from(signal).expect("termination signals are positive");
            let action = move || {
                let already_stopping = shutdown.load(Ordering::SeqCst);
                if Self::record_signal(&received, value) || already_stopping {
                    low_level::exit(status);
                }
                shutdown.store(true, Ordering::SeqCst);
            };
            // SAFETY: the action only uses lock-free atomics and signal-safe _exit.
            control.registrations.push(
                unsafe { low_level::register(signal, action) }
                    .map_err(|error| format!("cannot install signal handler: {error}"))?,
            );
        }
        Ok(control)
    }

    fn record_signal(received: &AtomicUsize, signal: usize) -> bool {
        // Claim the signal before publishing shutdown: overlapping handlers must
        // force exit even if the first handler has not reached that store yet.
        received.swap(signal, Ordering::SeqCst) != 0
    }

    fn try_begin_processing(&mut self) -> Result<(), usize> {
        self.received
            .compare_exchange(SIGNAL_STARTUP, 0, Ordering::SeqCst, Ordering::SeqCst)
            .map(|_| ())
    }

    pub fn begin_processing(&mut self) -> (Arc<AtomicBool>, Arc<AtomicUsize>) {
        if let Err(signal) = self.try_begin_processing() {
            // A startup handler may still be running on another thread.
            // Do not start processing or wait for consumer destruction.
            low_level::exit(128 + i32::try_from(signal).expect("registered signal fits in i32"));
        }
        (Arc::clone(&self.shutdown), Arc::clone(&self.received))
    }
}

impl Drop for SignalControl {
    fn drop(&mut self) {
        for registration in self.registrations.drain(..) {
            low_level::unregister(registration);
        }
    }
}

#[derive(Default)]
pub struct Stats {
    enabled: bool,
    admitted: AtomicU64,
    input_tombstones: AtomicU64,
    input_bytes: AtomicU64,
    dropped: AtomicU64,
    generated_tombstones: AtomicU64,
    passed: AtomicU64,
    projected: AtomicU64,
    invalid_json: AtomicU64,
    evaluation_failures: AtomicU64,
    output_records: AtomicU64,
    output_bytes: AtomicU64,
}

#[derive(Clone, Copy, Default)]
struct StatsSnapshot {
    admitted: u64,
    input_tombstones: u64,
    input_bytes: u64,
    dropped: u64,
    generated_tombstones: u64,
    passed: u64,
    projected: u64,
    invalid_json: u64,
    evaluation_failures: u64,
    output_records: u64,
    output_bytes: u64,
}

impl StatsSnapshot {
    fn since(self, previous: Self) -> Self {
        Self {
            admitted: self.admitted.saturating_sub(previous.admitted),
            input_tombstones: self
                .input_tombstones
                .saturating_sub(previous.input_tombstones),
            input_bytes: self.input_bytes.saturating_sub(previous.input_bytes),
            dropped: self.dropped.saturating_sub(previous.dropped),
            generated_tombstones: self
                .generated_tombstones
                .saturating_sub(previous.generated_tombstones),
            passed: self.passed.saturating_sub(previous.passed),
            projected: self.projected.saturating_sub(previous.projected),
            invalid_json: self.invalid_json.saturating_sub(previous.invalid_json),
            evaluation_failures: self
                .evaluation_failures
                .saturating_sub(previous.evaluation_failures),
            output_records: self.output_records.saturating_sub(previous.output_records),
            output_bytes: self.output_bytes.saturating_sub(previous.output_bytes),
        }
    }

    fn report(self, elapsed: Duration) -> String {
        format!(
            "admitted={} input_tombstones={} input_bytes={} dropped={} generated_tombstones={} passed={} projected={} invalid_json={} evaluation_failures={} output_records={} output_bytes={} elapsed_ms={}",
            self.admitted,
            self.input_tombstones,
            self.input_bytes,
            self.dropped,
            self.generated_tombstones,
            self.passed,
            self.projected,
            self.invalid_json,
            self.evaluation_failures,
            self.output_records,
            self.output_bytes,
            elapsed.as_millis(),
        )
    }
}

impl Stats {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            ..Self::default()
        }
    }

    pub fn report(&self, elapsed: Duration) -> String {
        self.snapshot().report(elapsed)
    }

    fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            admitted: self.admitted.load(Ordering::Relaxed),
            input_tombstones: self.input_tombstones.load(Ordering::Relaxed),
            input_bytes: self.input_bytes.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            generated_tombstones: self.generated_tombstones.load(Ordering::Relaxed),
            passed: self.passed.load(Ordering::Relaxed),
            projected: self.projected.load(Ordering::Relaxed),
            invalid_json: self.invalid_json.load(Ordering::Relaxed),
            evaluation_failures: self.evaluation_failures.load(Ordering::Relaxed),
            output_records: self.output_records.load(Ordering::Relaxed),
            output_bytes: self.output_bytes.load(Ordering::Relaxed),
        }
    }

    fn admit(&self, record: &OwnedRecord) {
        if !self.enabled {
            return;
        }
        self.admitted.fetch_add(1, Ordering::Relaxed);
        if record.payload.is_none() {
            self.input_tombstones.fetch_add(1, Ordering::Relaxed);
        }
        add(
            &self.input_bytes,
            record.payload.as_deref().map_or(0, <[u8]>::len),
        );
    }

    fn transformed(&self, action: &Action, issue: Option<ExecutionIssue>, source_tombstone: bool) {
        if !self.enabled {
            return;
        }
        match issue {
            Some(ExecutionIssue::InvalidJson) => {
                self.invalid_json.fetch_add(1, Ordering::Relaxed);
            }
            Some(ExecutionIssue::Evaluation) => {
                self.evaluation_failures.fetch_add(1, Ordering::Relaxed);
            }
            None => {}
        }
        match action {
            Action::Drop => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Action::Tombstone if !source_tombstone => {
                self.generated_tombstones.fetch_add(1, Ordering::Relaxed);
            }
            Action::Tombstone => {}
            Action::PassThrough(_) => {
                self.passed.fetch_add(1, Ordering::Relaxed);
            }
            Action::Project(_) => {
                self.projected.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn failed(&self, error: &TransformError) {
        if !self.enabled {
            return;
        }
        match error {
            TransformError::InvalidJson(_) => {
                self.invalid_json.fetch_add(1, Ordering::Relaxed);
            }
            TransformError::Evaluation { .. } => {
                self.evaluation_failures.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn emitted(&self, bytes: usize) {
        if self.enabled {
            self.output_records.fetch_add(1, Ordering::Relaxed);
            add(&self.output_bytes, bytes);
        }
    }
}

fn add(counter: &AtomicU64, value: usize) {
    counter.fetch_add(u64::try_from(value).unwrap_or(u64::MAX), Ordering::Relaxed);
}

struct WorkItem {
    sequence: u64,
    record: OwnedRecord,
}

struct RecordBatch {
    consumer: usize,
    items: Vec<WorkItem>,
}

struct CompletionBatch {
    consumer: usize,
    items: Vec<Completion>,
}

enum Destination {
    Evaluate(Sender<RecordBatch>),
    Write(Sender<CompletionBatch>, bool),
}

struct PollerBuffer {
    consumer: usize,
    destination: Destination,
    pending: Vec<WorkItem>,
    retained_bytes: usize,
}

#[derive(Debug)]
struct SourceRecord {
    partition: i32,
    offset: i64,
    timestamp: Option<Timestamp>,
    key: Option<Vec<u8>>,
    headers: Vec<Header>,
    payload_length: Option<usize>,
}

#[derive(Debug)]
struct Completion {
    // Unused source storage from drops, tombstones, and failures.
    spare_payload: Option<Vec<u8>>,
    consumer: usize,
    partition: i32,
    sequence: u64,
    retained_bytes: usize,
    source: SourceRecord,
    outcome: CompletionOutcome,
}

#[derive(Debug)]
enum CompletionOutcome {
    Action(Action),
    Fatal(String),
}

impl PollerBuffer {
    fn new(consumer: usize, destination: Destination) -> Self {
        Self {
            consumer,
            destination,
            pending: Vec::with_capacity(BATCH_RECORDS),
            retained_bytes: 0,
        }
    }

    fn push(&mut self, record: OwnedRecord, sequence: u64, stats: &Stats) -> Result<(), String> {
        self.retained_bytes += record.retained_bytes;
        self.pending.push(WorkItem { sequence, record });
        if self.pending.len() >= BATCH_RECORDS || self.retained_bytes >= BATCH_BYTES {
            self.flush(stats)?;
        }
        Ok(())
    }

    fn flush(&mut self, stats: &Stats) -> Result<(), String> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.retained_bytes = 0;
        let items = std::mem::take(&mut self.pending);
        match &self.destination {
            Destination::Evaluate(sender) => sender
                .send(RecordBatch {
                    consumer: self.consumer,
                    items,
                })
                .map_err(|error| error.to_string()),
            Destination::Write(sender, drop_tombstones) => {
                let items = items
                    .into_iter()
                    .map(|WorkItem { sequence, record }| {
                        let OwnedRecord {
                            partition,
                            offset,
                            timestamp,
                            key,
                            headers,
                            payload,
                            retained_bytes,
                        } = record;
                        let source_tombstone = payload.is_none();
                        let payload_length = payload.as_ref().map(Vec::len);
                        let action = match payload {
                            Some(bytes) => Action::PassThrough(PassPayload::Exact(bytes)),
                            None if *drop_tombstones => Action::Drop,
                            None => Action::Tombstone,
                        };
                        stats.transformed(&action, None, source_tombstone);
                        Completion {
                            consumer: self.consumer,
                            partition,
                            sequence,
                            retained_bytes,
                            spare_payload: None,
                            source: SourceRecord {
                                partition,
                                offset,
                                timestamp,
                                key,
                                headers,
                                payload_length,
                            },
                            outcome: CompletionOutcome::Action(action),
                        }
                    })
                    .collect();
                sender
                    .send(CompletionBatch {
                        consumer: self.consumer,
                        items,
                    })
                    .map_err(|error| error.to_string())
            }
        }
    }
}

fn worker_threads(config: &RuntimeConfig, pollers: usize) -> usize {
    if !config.needs_worker() {
        return 0;
    }
    let max_inflight = config.limits.max_inflight_records;
    match config.threads {
        WorkerThreads::Exact(threads) => threads.min(max_inflight),
        WorkerThreads::Auto => evaluator_count(
            thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1),
            pollers,
            max_inflight,
        ),
    }
}

fn evaluator_count(parallelism: usize, pollers: usize, max_inflight: usize) -> usize {
    parallelism
        .saturating_sub(pollers.saturating_add(1))
        .max(parallelism.div_ceil(2))
        .max(1)
        .min(max_inflight)
}

pub fn run_pipeline(
    config: &RuntimeConfig,
    inputs: Vec<KafkaInput>,
    writer: &mut impl Write,
    shutdown: Arc<AtomicBool>,
    received_signal: Arc<AtomicUsize>,
    stats: Arc<Stats>,
) -> Result<Option<i32>, PipelineError> {
    let capacity = config.limits.max_inflight_records;
    let batch_capacity = capacity.div_ceil(BATCH_RECORDS);
    let (work_tx, work_rx) = bounded::<RecordBatch>(batch_capacity);
    let (completion_tx, completion_rx) = bounded::<CompletionBatch>(batch_capacity);
    // Releases must fit every admitted record even while a poller is blocked sending work.
    let (release_txs, release_rxs): (Vec<_>, Vec<_>) = (0..inputs.len())
        .map(|_| bounded::<Vec<Release>>(capacity))
        .unzip();
    let started = Instant::now();
    let first_failure = Arc::new(OnceLock::new());
    let writer_aborted = Arc::new(AtomicBool::new(false));
    let shared_admission = Arc::new(SharedAdmission::new(config.limits, config.count_limit));
    let needs_worker = config.needs_worker();
    let evaluators = worker_threads(config, inputs.len());
    let input_plan = config.transform.input_plan();

    thread::scope(|scope| {
        let (stats_stop_tx, stats_reporter) = if let Some(interval) = config.stats_interval {
            let (stop_tx, stop_rx) = bounded::<()>(1);
            let reporter_stats = Arc::clone(&stats);
            match thread::Builder::new()
                .name("jkq-stats".to_owned())
                .spawn_scoped(scope, move || {
                    report_periodically(&reporter_stats, interval, started, stop_rx)
                }) {
                Ok(reporter) => (Some(stop_tx), Some(reporter)),
                Err(error) => {
                    thread_start_failure(
                        &first_failure,
                        &shutdown,
                        "statistics reporter thread",
                        error,
                    );
                    (None, None)
                }
            }
        } else {
            (None, None)
        };
        let mut pollers = Vec::with_capacity(inputs.len());
        for (consumer, (input, release_rx)) in inputs.into_iter().zip(release_rxs).enumerate() {
            let poller_shutdown = Arc::clone(&shutdown);
            let poller_stats = Arc::clone(&stats);
            let poller_failure = Arc::clone(&first_failure);
            let panic_shutdown = Arc::clone(&poller_shutdown);
            let panic_failure = Arc::clone(&poller_failure);
            let poller_admission = Arc::clone(&shared_admission);
            let destination = if needs_worker {
                Destination::Evaluate(work_tx.clone())
            } else {
                Destination::Write(completion_tx.clone(), config.transform.drop_tombstones)
            };
            let buffer = PollerBuffer::new(consumer, destination);
            match thread::Builder::new()
                .name(format!("jkq-kafka-poll-{consumer}"))
                .spawn_scoped(scope, move || {
                    guard_thread(&panic_shutdown, &panic_failure, "Kafka poll thread", || {
                        poll_loop(
                            config,
                            input,
                            buffer,
                            release_rx,
                            poller_admission,
                            poller_shutdown,
                            poller_stats,
                            poller_failure,
                        )
                    });
                }) {
                Ok(poller) => pollers.push(poller),
                Err(error) => {
                    thread_start_failure(&first_failure, &shutdown, "Kafka poll thread", error);
                    break;
                }
            }
        }
        drop(work_tx);

        let mut workers = Vec::with_capacity(evaluators);
        if needs_worker {
            for index in 0..evaluators {
                let input_plan = &input_plan;
                let receiver = work_rx.clone();
                let sender = completion_tx.clone();
                let worker_stats = Arc::clone(&stats);
                let worker_shutdown = Arc::clone(&shutdown);
                let worker_failure = Arc::clone(&first_failure);
                let worker_aborted = Arc::clone(&writer_aborted);
                match thread::Builder::new()
                    .name(format!("jkq-worker-{index}"))
                    .spawn_scoped(scope, move || {
                        guard_thread(&worker_shutdown, &worker_failure, "compute worker", || {
                            worker_loop(
                                config,
                                input_plan,
                                receiver,
                                sender,
                                worker_stats,
                                &worker_aborted,
                            )
                        });
                    }) {
                    Ok(worker) => workers.push(worker),
                    Err(error) => {
                        thread_start_failure(
                            &first_failure,
                            &shutdown,
                            "compute worker thread",
                            error,
                        );
                        break;
                    }
                }
            }
        }
        drop(work_rx);
        drop(completion_tx);

        let _ = writer_loop_with_abort(
            config,
            writer,
            completion_rx,
            release_txs,
            Arc::clone(&shutdown),
            &writer_aborted,
            Arc::clone(&stats),
            Arc::clone(&first_failure),
        );

        for worker in workers {
            if worker.join().is_err() {
                let error = PipelineError::Runtime("compute worker panicked".to_owned());
                record_failure(&first_failure, &error);
                shutdown.store(true, Ordering::SeqCst);
            }
        }
        for poller in pollers {
            if poller.join().is_err() {
                let error = PipelineError::Runtime("Kafka poll thread panicked".to_owned());
                record_failure(&first_failure, &error);
                shutdown.store(true, Ordering::SeqCst);
            }
        }
        drop(stats_stop_tx);
        if let Some(reporter) = stats_reporter
            && reporter.join().is_err()
        {
            let error = PipelineError::Runtime("statistics reporter thread panicked".to_owned());
            record_failure(&first_failure, &error);
            shutdown.store(true, Ordering::SeqCst);
        }
    });

    match Arc::try_unwrap(first_failure) {
        Ok(first_failure) => match first_failure.into_inner() {
            Some(error) => Err(error.into_error()),
            None => {
                let signal = received_signal.load(Ordering::SeqCst);
                Ok((signal != 0)
                    .then(|| i32::try_from(signal).expect("registered signal fits in i32")))
            }
        },
        Err(_) => Err(PipelineError::Runtime(
            "internal failure state remained shared after shutdown".to_owned(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn poll_loop(
    config: &RuntimeConfig,
    mut input: KafkaInput,
    buffer: PollerBuffer,
    release_rx: Receiver<Vec<Release>>,
    shared_admission: Arc<SharedAdmission>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<Stats>,
    first_failure: Arc<OnceLock<RecordedFailure>>,
) {
    let partitions = input.assigned_partitions();
    let mut admission = Admission::new(&partitions, input.max_inflight_per_partition());
    let mut buffer = Some(buffer);
    let mut pending: Option<OwnedRecord> = None;
    let mut stopping = false;

    loop {
        while let Ok(releases) = release_rx.try_recv() {
            if let Err(error) = release_batch(
                &mut admission,
                &shared_admission,
                &mut input.payload_buffers,
                releases,
            ) {
                runtime_failure(&first_failure, &shutdown, error);
            }
        }
        stopping |= shutdown.load(Ordering::SeqCst) || shared_admission.count_reached();
        if stopping {
            if let Some(mut buffer) = buffer.take()
                && let Err(error) = buffer.flush(&stats)
            {
                runtime_failure(
                    &first_failure,
                    &shutdown,
                    format!("cannot dispatch admitted record batch: {error}"),
                );
                break;
            }
            pending = None;
            if admission.total_records == 0 {
                break;
            }
        } else {
            let buffer = buffer
                .as_mut()
                .expect("running poller has an output buffer");
            let record = match pending.take() {
                Some(record) => record,
                None => match if buffer.pending.is_empty() {
                    input.poll()
                } else {
                    input.poll_with_timeout(Duration::ZERO)
                } {
                    Ok(PollEvent::Record(record)) => record,
                    Ok(PollEvent::Idle) => {
                        if let Err(error) = buffer.flush(&stats) {
                            runtime_failure(
                                &first_failure,
                                &shutdown,
                                format!("cannot dispatch admitted record batch: {error}"),
                            );
                            break;
                        }
                        continue;
                    }
                    Ok(PollEvent::Done) => {
                        stopping = true;
                        continue;
                    }
                    Err(error) => {
                        runtime_failure(&first_failure, &shutdown, error);
                        continue;
                    }
                },
            };
            let partition = record.partition;
            if admission.can_reserve(partition)
                && shared_admission.try_reserve(record.retained_bytes)
            {
                match admit(record, &mut admission, &shared_admission, buffer, &stats) {
                    Ok(sequence) => {
                        if config
                            .count_per_partition
                            .is_some_and(|limit| sequence + 1 >= limit)
                            && let Err(error) = input.finish(partition)
                        {
                            runtime_failure(&first_failure, &shutdown, error);
                        }
                    }
                    Err(error) => {
                        runtime_failure(&first_failure, &shutdown, error);
                        break;
                    }
                }
                continue;
            }
            pending = Some(record);
            if let Err(error) = buffer.flush(&stats) {
                runtime_failure(
                    &first_failure,
                    &shutdown,
                    format!("cannot dispatch admitted record batch: {error}"),
                );
                break;
            }
        }
        match release_rx.recv_timeout(CONTROL_POLL) {
            Ok(releases) => {
                if let Err(error) = release_batch(
                    &mut admission,
                    &shared_admission,
                    &mut input.payload_buffers,
                    releases,
                ) {
                    runtime_failure(&first_failure, &shutdown, error);
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                runtime_failure(
                    &first_failure,
                    &shutdown,
                    "completion release channel closed early".to_owned(),
                );
                break;
            }
        }
    }
}

fn release_batch(
    admission: &mut Admission,
    shared: &SharedAdmission,
    payload_buffers: &mut PayloadBuffers,
    releases: Vec<Release>,
) -> Result<(), String> {
    let records = releases.len();
    let bytes = releases.iter().try_fold(0_usize, |total, release| {
        total
            .checked_add(release.retained_bytes)
            .ok_or_else(|| "release byte count overflowed usize".to_owned())
    })?;
    for release in releases {
        admission.release(release.partition)?;
        if let Some(payload) = release.payload {
            payload_buffers.recycle(payload);
        }
    }
    shared.release(records, bytes)
}

fn runtime_failure(first: &OnceLock<RecordedFailure>, shutdown: &AtomicBool, message: String) {
    record_failure(first, &PipelineError::Runtime(message));
    shutdown.store(true, Ordering::SeqCst);
}

fn thread_start_failure(
    first: &OnceLock<RecordedFailure>,
    shutdown: &AtomicBool,
    role: &str,
    error: io::Error,
) {
    let _ = first.set(RecordedFailure::Startup(format!(
        "cannot start {role}: {error}"
    )));
    shutdown.store(true, Ordering::SeqCst);
}

fn guard_thread<T>(
    shutdown: &AtomicBool,
    first: &OnceLock<RecordedFailure>,
    role: &str,
    task: impl FnOnce() -> T,
) -> Option<T> {
    match catch_unwind(AssertUnwindSafe(task)) {
        Ok(result) => Some(result),
        Err(_) => {
            let error = PipelineError::Runtime(format!("{role} panicked"));
            record_failure(first, &error);
            shutdown.store(true, Ordering::SeqCst);
            None
        }
    }
}

fn report_periodically(stats: &Stats, interval: Duration, started: Instant, stop: Receiver<()>) {
    let mut previous = StatsSnapshot::default();
    let mut previous_elapsed = Duration::ZERO;
    while matches!(
        stop.recv_timeout(interval),
        Err(crossbeam_channel::RecvTimeoutError::Timeout)
    ) {
        let elapsed = started.elapsed();
        let current = stats.snapshot();
        eprintln!(
            "jkq: stats window {}",
            current
                .since(previous)
                .report(elapsed.saturating_sub(previous_elapsed))
        );
        previous = current;
        previous_elapsed = elapsed;
    }
}

fn admit(
    record: OwnedRecord,
    admission: &mut Admission,
    shared: &SharedAdmission,
    buffer: &mut PollerBuffer,
    stats: &Stats,
) -> Result<u64, String> {
    let partition = record.partition;
    let retained_bytes = record.retained_bytes;
    let sequence = match admission.reserve(partition) {
        Ok(sequence) => sequence,
        Err(error) => {
            shared.release(1, retained_bytes)?;
            return Err(error);
        }
    };
    stats.admit(&record);
    buffer
        .push(record, sequence, stats)
        .map_err(|error| format!("cannot dispatch admitted record batch: {error}"))?;
    Ok(sequence)
}

fn worker_loop(
    config: &RuntimeConfig,
    input_plan: &jx::InputPlan<'_>,
    work_rx: Receiver<RecordBatch>,
    completion_tx: Sender<CompletionBatch>,
    stats: Arc<Stats>,
    writer_aborted: &AtomicBool,
) {
    let mut worker = jsonata::Worker::new(
        &config.transform,
        input_plan,
        config.output.embeds_json(),
        config
            .limits
            .max_inflight_bytes
            .min(MAX_REUSABLE_PAYLOAD_CAPACITY),
    );
    for work_batch in work_rx {
        let RecordBatch { consumer, items } = work_batch;
        let mut completions = Vec::with_capacity(items.len());
        for work in items {
            let WorkItem { sequence, record } = work;
            let OwnedRecord {
                partition,
                offset,
                timestamp,
                key,
                headers,
                mut payload,
                retained_bytes,
            } = record;
            let source_tombstone = payload.is_none();
            let payload_length = payload.as_ref().map(Vec::len);
            let outcome = if writer_aborted.load(Ordering::Relaxed) {
                CompletionOutcome::Action(Action::Drop)
            } else {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    worker.execute_report(
                        &mut payload,
                        &crate::output::SourceMetadata {
                            topic: &config.topic,
                            partition,
                            offset,
                            timestamp,
                            key: key.as_deref(),
                            headers: &headers,
                            value_length: payload_length,
                        },
                        config.errors,
                    )
                }));
                match result {
                    Ok(Ok(execution)) => {
                        stats.transformed(&execution.action, execution.issue, source_tombstone);
                        CompletionOutcome::Action(execution.action)
                    }
                    Ok(Err(transform_error)) => {
                        stats.failed(&transform_error);
                        CompletionOutcome::Fatal(format!(
                            "transform failed at {} partition {partition} offset {offset}: {transform_error}",
                            config.topic
                        ))
                    }
                    Err(_) => CompletionOutcome::Fatal(format!(
                        "compute worker panicked at {} partition {partition} offset {offset}",
                        config.topic
                    )),
                }
            };
            completions.push(Completion {
                consumer,
                partition,
                sequence,
                retained_bytes,
                spare_payload: payload,
                source: SourceRecord {
                    partition,
                    offset,
                    timestamp,
                    key,
                    headers,
                    payload_length,
                },
                outcome,
            });
        }
        if completion_tx
            .send(CompletionBatch {
                consumer,
                items: completions,
            })
            .is_err()
        {
            break;
        }
    }
}

#[cfg(test)]
fn writer_loop(
    config: &RuntimeConfig,
    writer: &mut impl Write,
    completion_rx: Receiver<CompletionBatch>,
    release_txs: Vec<Sender<Vec<Release>>>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<Stats>,
    first_failure: Arc<OnceLock<RecordedFailure>>,
) -> Result<(), PipelineError> {
    let writer_aborted = AtomicBool::new(false);
    writer_loop_with_abort(
        config,
        writer,
        completion_rx,
        release_txs,
        shutdown,
        &writer_aborted,
        stats,
        first_failure,
    )
}

#[allow(clippy::too_many_arguments)]
fn writer_loop_with_abort(
    config: &RuntimeConfig,
    writer: &mut impl Write,
    completion_rx: Receiver<CompletionBatch>,
    release_txs: Vec<Sender<Vec<Release>>>,
    shutdown: Arc<AtomicBool>,
    writer_aborted: &AtomicBool,
    stats: Arc<Stats>,
    first_failure: Arc<OnceLock<RecordedFailure>>,
) -> Result<(), PipelineError> {
    // Keep channel owners outside the unwind boundary until the panic is recorded.
    guard_thread(&shutdown, &first_failure, "output writer", || {
        write_completions(
            config,
            writer,
            &completion_rx,
            &release_txs,
            &shutdown,
            writer_aborted,
            &stats,
            &first_failure,
        )
    })
    .unwrap_or_else(|| Err(PipelineError::Runtime("output writer panicked".to_owned())))
}

#[allow(clippy::too_many_arguments)]
fn write_completions(
    config: &RuntimeConfig,
    writer: &mut impl Write,
    completion_rx: &Receiver<CompletionBatch>,
    release_txs: &[Sender<Vec<Release>>],
    shutdown: &AtomicBool,
    writer_aborted: &AtomicBool,
    stats: &Stats,
    first_failure: &OnceLock<RecordedFailure>,
) -> Result<(), PipelineError> {
    let mut orderer = Orderer::default();
    let mut ready = Vec::new();
    let mut failure = match first_failure.get() {
        Some(RecordedFailure::Startup(message)) => {
            writer_aborted.store(true, Ordering::Relaxed);
            Some(PipelineError::Runtime(message.clone()))
        }
        _ => None,
    };
    let mut payload_buffer = Vec::new();
    let ordered = !config.unordered && config.needs_worker();
    for completion_batch in completion_rx {
        let CompletionBatch { consumer, items } = completion_batch;
        let mut releases = Vec::with_capacity(items.len());
        for completion in items {
            debug_assert_eq!(completion.consumer, consumer);
            let direct = if ordered {
                ready.clear();
                if let Err((message, completion)) = orderer.insert(completion, &mut ready) {
                    let completion = *completion;
                    release(&mut releases, completion);
                    writer_failure(
                        &mut failure,
                        first_failure,
                        shutdown,
                        writer_aborted,
                        PipelineError::Runtime(message),
                    );
                }
                None
            } else {
                Some(completion)
            };
            for completion in direct.into_iter().chain(ready.drain(..)) {
                if failure.is_none() {
                    match completion.outcome {
                        CompletionOutcome::Fatal(ref message) => {
                            writer_failure(
                                &mut failure,
                                first_failure,
                                shutdown,
                                writer_aborted,
                                PipelineError::Runtime(message.clone()),
                            );
                        }
                        CompletionOutcome::Action(ref action) => {
                            if let Err(error) = write_action(
                                config,
                                writer,
                                &completion.source,
                                action,
                                &mut payload_buffer,
                                stats,
                            ) {
                                writer_failure(
                                    &mut failure,
                                    first_failure,
                                    shutdown,
                                    writer_aborted,
                                    PipelineError::Output(error),
                                );
                            }
                        }
                    }
                }
                release(&mut releases, completion);
            }
        }
        if !releases.is_empty() {
            let _ = release_txs[consumer].send(releases);
        }
    }

    let pending = orderer.take_pending();
    if !pending.is_empty() {
        let mut releases = (0..release_txs.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        for completion in pending {
            release(&mut releases[completion.consumer], completion);
        }
        for (release_tx, releases) in release_txs.iter().zip(releases) {
            if !releases.is_empty() {
                let _ = release_tx.send(releases);
            }
        }
        writer_failure(
            &mut failure,
            first_failure,
            shutdown,
            writer_aborted,
            PipelineError::Runtime(
                "completion channel closed with a partition sequence gap".to_owned(),
            ),
        );
    }
    if !matches!(failure, Some(PipelineError::Output(_)))
        && let Err(error) = writer.flush()
    {
        writer_failure(
            &mut failure,
            first_failure,
            shutdown,
            writer_aborted,
            PipelineError::Output(error),
        );
    }
    failure.map_or(Ok(()), Err)
}

fn writer_failure(
    failure: &mut Option<PipelineError>,
    first: &OnceLock<RecordedFailure>,
    shutdown: &AtomicBool,
    writer_aborted: &AtomicBool,
    error: PipelineError,
) {
    record_failure(first, &error);
    failure.get_or_insert(error);
    writer_aborted.store(true, Ordering::Relaxed);
    shutdown.store(true, Ordering::SeqCst);
}

fn release(releases: &mut Vec<Release>, completion: Completion) {
    let payload = match completion.outcome {
        CompletionOutcome::Action(Action::PassThrough(PassPayload::Exact(bytes)))
        | CompletionOutcome::Action(Action::PassThrough(PassPayload::Json { bytes, .. }))
        | CompletionOutcome::Action(Action::Project(bytes)) => Some(bytes),
        _ => completion.spare_payload,
    };
    releases.push(Release {
        partition: completion.partition,
        retained_bytes: completion.retained_bytes,
        payload,
    });
}

fn write_action(
    config: &RuntimeConfig,
    writer: &mut impl Write,
    source: &SourceRecord,
    action: &Action,
    payload_buffer: &mut Vec<u8>,
    stats: &Stats,
) -> io::Result<()> {
    let embeds_json = config.output.embeds_json();
    let (payload, emitted_action) = match action {
        Action::Drop => return Ok(()),
        Action::Tombstone => (Payload::Tombstone, EmittedAction::Tombstone),
        Action::PassThrough(PassPayload::Exact(_)) if embeds_json => {
            return Err(io::Error::other(
                "JSON-value envelope received a non-JSON pass-through payload",
            ));
        }
        Action::PassThrough(PassPayload::Exact(bytes)) => {
            (Payload::Bytes(bytes), EmittedAction::PassThrough)
        }
        Action::PassThrough(PassPayload::Json {
            bytes,
            source_length,
        }) if embeds_json => (
            Payload::Json {
                bytes,
                source_length: *source_length,
            },
            EmittedAction::PassThrough,
        ),
        Action::PassThrough(PassPayload::Json { .. }) => {
            return Err(io::Error::other(
                "JSON pass-through payload requires a JSON-value envelope",
            ));
        }
        Action::Project(bytes) if embeds_json => (
            Payload::Json {
                bytes,
                source_length: bytes.len(),
            },
            EmittedAction::Project,
        ),
        Action::Project(bytes) => (Payload::Bytes(bytes), EmittedAction::Project),
    };
    let mut output_record = OutputRecord {
        topic: &config.topic,
        partition: source.partition,
        offset: source.offset,
        timestamp: source.timestamp,
        key: source.key.as_deref(),
        headers: &source.headers,
        source_payload_length: source.payload_length,
        payload,
        action: emitted_action,
    };
    let output_bytes = match &config.output {
        OutputPlan::Format {
            payload_format,
            format,
        } => {
            if let Some(payload_format) = payload_format
                && !matches!(output_record.payload, Payload::Tombstone)
            {
                payload_buffer.clear();
                payload_format.write_to(&output_record, payload_buffer)?;
                output_record.payload = Payload::Bytes(payload_buffer);
            }
            format.write_to(&output_record, writer)?
        }
        OutputPlan::Envelope(_) => {
            output::write_envelope(&output_record, config.timestamp_format, writer)?
        }
    };
    if config.unbuffered {
        writer.flush()?;
    }
    stats.emitted(output_bytes);
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::RawCli;

    fn completion(partition: i32, sequence: u64, bytes: usize, action: Action) -> Completion {
        Completion {
            consumer: 0,
            partition,
            sequence,
            retained_bytes: bytes,
            spare_payload: None,
            source: SourceRecord {
                partition,
                offset: i64::try_from(sequence).unwrap(),
                timestamp: None,
                key: None,
                headers: Vec::new(),
                payload_length: None,
            },
            outcome: CompletionOutcome::Action(action),
        }
    }

    fn fatal_completion(partition: i32, sequence: u64, bytes: usize) -> Completion {
        let mut completion = completion(partition, sequence, bytes, Action::Drop);
        completion.outcome = CompletionOutcome::Fatal("fatal transform".to_owned());
        completion
    }

    fn pass(bytes: &[u8]) -> Action {
        Action::PassThrough(PassPayload::Exact(bytes.to_vec()))
    }

    fn config(arguments: &[&str]) -> RuntimeConfig {
        let mut base = vec!["jkq", "-b", "unused", "-t", "events", "-p", "0"];
        base.extend_from_slice(arguments);
        RawCli::try_parse_from(base).unwrap().resolve().unwrap()
    }

    fn assert_all_capacity_released(shared: &SharedAdmission, limits: crate::cli::RuntimeLimits) {
        assert!(shared.try_reserve(limits.max_inflight_bytes));
        for _ in 1..limits.max_inflight_records {
            assert!(shared.try_reserve(0));
        }
        assert!(!shared.try_reserve(0));
        shared
            .release(limits.max_inflight_records, limits.max_inflight_bytes)
            .unwrap();
    }

    #[test]
    fn startup_signal_prevents_the_processing_handoff() {
        for signal in [SIGINT, SIGTERM] {
            let mut control = SignalControl::new();
            let signal = usize::try_from(signal).unwrap();

            assert!(SignalControl::record_signal(&control.received, signal));
            // The handler can be suspended before _exit on another thread.
            assert_eq!(control.try_begin_processing(), Err(signal));
            assert_eq!(control.received.load(Ordering::SeqCst), signal);
        }
    }

    #[test]
    fn processing_signals_force_exit_before_shutdown_is_published() {
        for first in [SIGINT, SIGTERM] {
            for second in [SIGINT, SIGTERM] {
                let mut control = SignalControl::new();
                assert_eq!(control.try_begin_processing(), Ok(()));
                let first = usize::try_from(first).unwrap();
                let second = usize::try_from(second).unwrap();

                assert!(!SignalControl::record_signal(&control.received, first));
                assert_eq!(control.received.load(Ordering::SeqCst), first);
                // Model a nested or concurrent handler before the first one
                // publishes shutdown. The second signal must still force exit.
                assert!(!control.shutdown.load(Ordering::SeqCst));
                assert!(SignalControl::record_signal(&control.received, second));
                assert_eq!(control.received.load(Ordering::SeqCst), second);
            }
        }
    }

    #[test]
    fn final_flush_signal_is_reported_unless_a_failure_was_recorded() {
        struct SignalOnFlush<'a> {
            control: &'a SignalControl,
            signal: i32,
            fail: bool,
        }

        impl Write for SignalOnFlush<'_> {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                unreachable!("no input records")
            }

            fn flush(&mut self) -> io::Result<()> {
                assert!(!SignalControl::record_signal(
                    &self.control.received,
                    usize::try_from(self.signal).unwrap(),
                ));
                self.control.shutdown.store(true, Ordering::SeqCst);
                if self.fail {
                    Err(io::Error::other("final flush failed"))
                } else {
                    Ok(())
                }
            }
        }

        let config = config(&[]);
        for signal in [SIGINT, SIGTERM] {
            for fail in [false, true] {
                let mut control = SignalControl::new();
                let (shutdown, received) = control.begin_processing();
                let mut writer = SignalOnFlush {
                    control: &control,
                    signal,
                    fail,
                };
                // No Kafka inputs are needed to isolate the post-polling flush:
                // no poller can observe the signal recorded by this writer.
                let result = run_pipeline(
                    &config,
                    Vec::new(),
                    &mut writer,
                    shutdown,
                    received,
                    Arc::new(Stats::default()),
                );

                if fail {
                    assert!(matches!(result, Err(PipelineError::Output(ref error))
                        if error.to_string() == "final flush failed"));
                } else {
                    assert_eq!(result.unwrap(), Some(signal));
                }
            }
        }
    }

    #[test]
    fn thread_start_failure_records_the_error_and_requests_shutdown() {
        let first = OnceLock::new();
        let shutdown = AtomicBool::new(false);

        thread_start_failure(
            &first,
            &shutdown,
            "compute worker thread",
            io::Error::other("resource limit"),
        );

        assert!(shutdown.load(Ordering::SeqCst));
        let Some(RecordedFailure::Startup(message)) = first.get() else {
            panic!("expected a startup failure");
        };
        assert_eq!(
            message,
            "cannot start compute worker thread: resource limit"
        );
    }

    #[test]
    fn identity_preserves_exact_source_bytes() {
        let (completion_tx, completion_rx) = bounded(1);
        let mut buffer = PollerBuffer::new(0, Destination::Write(completion_tx, false));
        let limits = crate::cli::RuntimeLimits {
            max_inflight_records: 1,
            max_inflight_bytes: 1024,
            max_inflight_per_partition: 1,
        };
        let mut admission = Admission::new(&[0], limits.max_inflight_per_partition);
        let shared = SharedAdmission::new(limits, None);
        assert!(shared.try_reserve(5));
        admit(
            OwnedRecord {
                partition: 0,
                offset: 7,
                timestamp: None,
                key: None,
                headers: Vec::new(),
                payload: Some(b"exact".to_vec()),
                retained_bytes: 5,
            },
            &mut admission,
            &shared,
            &mut buffer,
            &Stats::default(),
        )
        .unwrap();
        buffer.flush(&Stats::default()).unwrap();

        let batch = completion_rx.recv().unwrap();
        assert_eq!(batch.items.len(), 1);
        let completion = &batch.items[0];
        assert_eq!(completion.sequence, 0);
        assert!(matches!(
            completion.outcome,
            CompletionOutcome::Action(Action::PassThrough(PassPayload::Exact(ref bytes)))
                if bytes == b"exact"
        ));
    }

    #[test]
    fn identity_drops_source_tombstones_when_requested() {
        let (completion_tx, completion_rx) = bounded(1);
        let mut buffer = PollerBuffer::new(0, Destination::Write(completion_tx, true));
        buffer
            .push(
                OwnedRecord {
                    partition: 0,
                    offset: 7,
                    timestamp: None,
                    key: None,
                    headers: Vec::new(),
                    payload: None,
                    retained_bytes: 0,
                },
                0,
                &Stats::default(),
            )
            .unwrap();
        buffer.flush(&Stats::default()).unwrap();

        assert!(matches!(
            completion_rx.recv().unwrap().items[0].outcome,
            CompletionOutcome::Action(Action::Drop)
        ));
    }

    #[test]
    fn explicit_threads_set_the_evaluator_count_within_admission() {
        assert_eq!(
            worker_threads(&config(&["--threads", "2", "--drop-if", "false"]), 1),
            2
        );
        assert_eq!(
            worker_threads(
                &config(&[
                    "--threads",
                    "64",
                    "--max-inflight-records",
                    "4",
                    "--max-inflight-per-partition",
                    "4",
                    "--project",
                    "id",
                ]),
                1
            ),
            4
        );
        assert_eq!(worker_threads(&config(&["--threads", "2"]), 1), 0);
        let auto = config(&["--drop-if", "false"]);
        let cpus = thread::available_parallelism().map_or(1, usize::from);
        assert_eq!(worker_threads(&auto, 3), evaluator_count(cpus, 3, 8192));
    }

    #[test]
    fn automatic_evaluators_leave_capacity_for_polling_and_output() {
        assert_eq!(evaluator_count(10, 1, 8192), 8);
        assert_eq!(evaluator_count(10, 4, 8192), 5);
        assert_eq!(evaluator_count(10, 8, 8192), 5);
        assert_eq!(evaluator_count(1, 1, 8192), 1);
        assert_eq!(evaluator_count(10, 1, 1), 1);
    }

    #[test]
    fn disabled_statistics_do_not_touch_counters() {
        let stats = Stats::default();
        stats.emitted(10);
        assert!(stats.report(Duration::ZERO).starts_with("admitted=0 "));
        assert!(stats.report(Duration::ZERO).contains("output_bytes=0 "));
    }

    #[test]
    fn statistics_snapshot_reports_only_the_latest_window() {
        let stats = Stats::new(true);
        stats.emitted(10);
        let previous = stats.snapshot();
        stats.transformed(&Action::Drop, None, false);
        stats.emitted(7);

        let report = stats
            .snapshot()
            .since(previous)
            .report(Duration::from_millis(25));
        assert!(report.contains("dropped=1 "));
        assert!(report.contains("output_records=1 output_bytes=7 elapsed_ms=25"));
    }

    #[test]
    fn periodic_statistics_accept_the_largest_cli_duration() {
        let config = config(&["--stats-interval", "18446744073709551615ms"]);
        let (stop, stop_rx) = bounded::<()>(1);
        drop(stop);

        report_periodically(
            &Stats::default(),
            config.stats_interval.unwrap(),
            Instant::now(),
            stop_rx,
        );
    }

    #[test]
    fn json_value_envelope_embeds_projected_payload() {
        let config = config(&[
            "-J",
            "--envelope-payload",
            "value",
            "--project",
            r#"{"id":id}"#,
        ]);
        let source = SourceRecord {
            partition: 0,
            offset: 7,
            timestamp: None,
            key: None,
            headers: Vec::new(),
            payload_length: Some(12),
        };
        let mut output = Vec::new();

        write_action(
            &config,
            &mut output,
            &source,
            &Action::Project(br#"{"id":1}"#.to_vec()),
            &mut Vec::new(),
            &Stats::default(),
        )
        .unwrap();

        assert!(output.ends_with(
            br#""action":"project","payload":{"id":1},"payloadEncoding":"json","payloadLength":8}
"#
        ));
    }

    #[test]
    fn envelope_timestamp_format_is_writer_local() {
        let source = SourceRecord {
            partition: 0,
            offset: 7,
            timestamp: Some(Timestamp {
                milliseconds: -1,
                kind: crate::output::TimestampType::LogAppendTime,
            }),
            key: None,
            headers: Vec::new(),
            payload_length: Some(3),
        };
        for (arguments, expected) in [
            (
                vec!["-J", "--timestamp-format", "iso8601"],
                concat!(
                    "{\"topic\":\"events\",\"partition\":0,\"offset\":7,",
                    "\"timestamp\":\"1969-12-31T23:59:59.999Z\",\"timestampType\":\"logAppendTime\",",
                    "\"key\":null,\"keyEncoding\":null,\"keyLength\":-1,\"headers\":[],",
                    "\"action\":\"pass\",\"payload\":\"raw\",\"payloadEncoding\":\"utf8\",\"payloadLength\":3}\n"
                ),
            ),
            (vec!["-f", "%T:%s"], "-1:raw"),
        ] {
            let mut output = Vec::new();
            write_action(
                &config(&arguments),
                &mut output,
                &source,
                &pass(b"raw"),
                &mut Vec::new(),
                &Stats::default(),
            )
            .unwrap();
            assert_eq!(output, expected.as_bytes());
        }
    }

    #[test]
    fn payload_format_updates_final_length_and_preserves_tombstones() {
        let config = config(&[
            "--payload-format",
            r#"{"partition":%p,"offset":%o,"payload":%s}"#,
            "-f",
            "%k\\t%S\\t%s\\n",
        ]);
        let source = SourceRecord {
            partition: 3,
            offset: 42,
            timestamp: None,
            key: Some(b"id".to_vec()),
            headers: Vec::new(),
            payload_length: Some(8),
        };
        let mut output = Vec::new();
        let mut payload_buffer = Vec::new();

        write_action(
            &config,
            &mut output,
            &source,
            &Action::Project(br#"{"id":1}"#.to_vec()),
            &mut payload_buffer,
            &Stats::default(),
        )
        .unwrap();
        write_action(
            &config,
            &mut output,
            &source,
            &Action::Tombstone,
            &mut payload_buffer,
            &Stats::default(),
        )
        .unwrap();

        assert_eq!(
            output,
            b"id\t46\t{\"partition\":3,\"offset\":42,\"payload\":{\"id\":1}}\nid\t-1\t\n"
        );
    }

    #[test]
    fn writer_suppresses_output_after_a_startup_failure() {
        let config = config(&["-f", "%s"]);
        let (completion_tx, completion_rx) = bounded(1);
        let (release_tx, release_rx) = bounded(1);
        completion_tx
            .send(CompletionBatch {
                consumer: 0,
                items: vec![completion(0, 0, 1, pass(b"data"))],
            })
            .unwrap();
        drop(completion_tx);

        let shutdown = Arc::new(AtomicBool::new(false));
        let first_failure = Arc::new(OnceLock::new());
        thread_start_failure(
            &first_failure,
            &shutdown,
            "Kafka poll thread",
            io::Error::other("resource limit"),
        );
        let mut output = Vec::new();
        let error = writer_loop(
            &config,
            &mut output,
            completion_rx,
            vec![release_tx],
            shutdown,
            Arc::new(Stats::default()),
            first_failure,
        )
        .unwrap_err();

        assert!(matches!(
            error,
            PipelineError::Runtime(ref message)
                if message == "cannot start Kafka poll thread: resource limit"
        ));
        assert!(output.is_empty());
        assert_eq!(release_rx.iter().flatten().count(), 1);
    }

    #[test]
    fn ordered_writer_routes_interleaved_reverse_completions_to_each_owner() {
        let config = config(&["--drop-if", "false", "-f", "%p:%o:%S:%s\\n"]);
        let limits = crate::cli::RuntimeLimits {
            max_inflight_records: 6,
            max_inflight_bytes: 21,
            max_inflight_per_partition: 3,
        };
        let shared = SharedAdmission::new(limits, None);
        let mut admissions = [Admission::new(&[7], 3), Admission::new(&[9], 3)];
        for (owner, partition) in [(0, 7), (1, 9)] {
            for bytes in (1 + owner * 3)..=(3 + owner * 3) {
                assert!(shared.try_reserve(bytes));
                admissions[owner].reserve(partition).unwrap();
            }
        }
        let (completion_tx, completion_rx) = bounded(6);
        let (release_txs, release_rxs): (Vec<_>, Vec<_>) = (0..2).map(|_| bounded(6)).unzip();
        // Each ordered partition has one owner; both retain results across batches.
        for (owner, mut item) in [
            (0, completion(7, 2, 3, Action::Tombstone)),
            (1, completion(9, 2, 6, Action::Drop)),
            (0, completion(7, 1, 2, Action::Drop)),
            (1, completion(9, 0, 4, pass(b"x"))),
            (0, completion(7, 0, 1, pass(b"a"))),
            (1, completion(9, 1, 5, pass(b"y"))),
        ] {
            item.consumer = owner;
            completion_tx
                .send(CompletionBatch {
                    consumer: owner,
                    items: vec![item],
                })
                .unwrap();
        }
        drop(completion_tx);

        let mut output = Vec::new();
        writer_loop(
            &config,
            &mut output,
            completion_rx,
            release_txs,
            Arc::new(AtomicBool::new(false)),
            Arc::new(Stats::default()),
            Arc::new(OnceLock::new()),
        )
        .unwrap();

        let output = String::from_utf8(output).unwrap();
        let lines = output.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 4);
        for (partition, expected) in [
            ("7:", vec!["7:0:1:a", "7:2:-1:"]),
            ("9:", vec!["9:0:1:x", "9:1:1:y"]),
        ] {
            assert_eq!(
                lines
                    .iter()
                    .copied()
                    .filter(|line| line.starts_with(partition))
                    .collect::<Vec<_>>(),
                expected
            );
        }
        for (owner, (partition, release_rx)) in [7, 9].into_iter().zip(release_rxs).enumerate() {
            let releases = release_rx.iter().flatten().collect::<Vec<_>>();
            let mut charges = releases
                .iter()
                .map(|release| (release.partition, release.retained_bytes))
                .collect::<Vec<_>>();
            charges.sort_unstable();
            assert_eq!(
                charges,
                (1 + owner * 3..=3 + owner * 3)
                    .map(|bytes| (partition, bytes))
                    .collect::<Vec<_>>()
            );
            release_batch(
                &mut admissions[owner],
                &shared,
                &mut PayloadBuffers::new(limits),
                releases,
            )
            .unwrap();
            assert_eq!(admissions[owner].total_records, 0);
        }
        assert_all_capacity_released(&shared, limits);
    }

    #[test]
    fn first_signal_drains_admitted_transforms_and_releases_credits() {
        let mut config = config(&["--drop-if", "id = 10", "--project", "id", "-f", "%s\\n"]);
        config.limits = crate::cli::RuntimeLimits {
            max_inflight_records: 3,
            max_inflight_bytes: 27,
            max_inflight_per_partition: 3,
        };
        for signal in [SIGINT, SIGTERM] {
            let mut control = SignalControl::new();
            let (shutdown, received) = control.begin_processing();
            let stats = Arc::new(Stats::new(true));
            let shared = SharedAdmission::new(config.limits, None);
            let mut admission = Admission::new(&[0], 3);
            let (work_tx, work_rx) = bounded(3);
            let mut buffer = PollerBuffer::new(0, Destination::Evaluate(work_tx));
            for (offset, payload) in [br#"{"id":0}"#.as_slice(), br#"{"id":10}"#, br#"{"id":200}"#]
                .into_iter()
                .enumerate()
            {
                assert!(shared.try_reserve(payload.len()));
                admit(
                    OwnedRecord {
                        partition: 0,
                        offset: i64::try_from(offset).unwrap(),
                        timestamp: None,
                        key: None,
                        headers: Vec::new(),
                        payload: Some(payload.to_vec()),
                        retained_bytes: payload.len(),
                    },
                    &mut admission,
                    &shared,
                    &mut buffer,
                    &stats,
                )
                .unwrap();
                buffer.flush(&stats).unwrap();
            }
            drop(buffer);
            assert_eq!(admission.total_records, 3);
            assert_eq!(stats.snapshot().admitted, 3);
            assert_eq!(stats.snapshot().projected, 0);
            assert!(!SignalControl::record_signal(
                &received,
                usize::try_from(signal).unwrap()
            ));
            shutdown.store(true, Ordering::SeqCst);

            // Evaluation starts after the signal; delivery models independent
            // evaluators finishing the admitted batches in reverse order.
            let (completion_tx, completion_rx) = bounded(3);
            worker_loop(
                &config,
                &config.transform.input_plan(),
                work_rx,
                completion_tx,
                Arc::clone(&stats),
                &AtomicBool::new(false),
            );
            let batches = completion_rx.iter().collect::<Vec<_>>();
            let (completion_tx, completion_rx) = bounded(3);
            for batch in batches.into_iter().rev() {
                completion_tx.send(batch).unwrap();
            }
            drop(completion_tx);
            let (release_tx, release_rx) = bounded(3);
            let first = Arc::new(OnceLock::new());
            let mut output = Vec::new();
            writer_loop(
                &config,
                &mut output,
                completion_rx,
                vec![release_tx],
                Arc::clone(&shutdown),
                Arc::clone(&stats),
                Arc::clone(&first),
            )
            .unwrap();
            assert_eq!(output, b"0\n200\n");
            assert_eq!(stats.snapshot().projected, 2);
            assert_eq!(stats.snapshot().dropped, 1);
            assert_eq!(stats.snapshot().output_records, 2);
            assert!(first.get().is_none());
            assert_eq!(
                received.load(Ordering::SeqCst),
                usize::try_from(signal).unwrap()
            );
            let releases = release_rx.iter().flatten().collect::<Vec<_>>();
            // Distinct source sizes identify each credit without relying on buffer reuse.
            let mut charges = releases
                .iter()
                .map(|release| (release.partition, release.retained_bytes))
                .collect::<Vec<_>>();
            charges.sort_unstable();
            assert_eq!(charges, [(0, 8), (0, 9), (0, 10)]);
            release_batch(
                &mut admission,
                &shared,
                &mut PayloadBuffers::new(config.limits),
                releases,
            )
            .unwrap();
            assert_eq!(admission.total_records, 0);
            assert_all_capacity_released(&shared, config.limits);
        }
    }

    #[test]
    fn ordered_writer_stops_at_first_fatal_result_and_releases_every_completion() {
        struct FlushError(Vec<u8>);

        impl Write for FlushError {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                Err(io::Error::other("flush failed"))
            }
        }

        let config = config(&["--drop-if", "false"]);
        let (completion_tx, completion_rx) = bounded(3);
        let (release_tx, release_rx) = bounded(3);
        completion_tx
            .send(CompletionBatch {
                consumer: 0,
                items: vec![
                    completion(0, 2, 3, pass(b"c")),
                    fatal_completion(0, 1, 2),
                    completion(0, 0, 1, pass(b"a")),
                ],
            })
            .unwrap();
        drop(completion_tx);

        let shutdown = Arc::new(AtomicBool::new(false));
        let first_failure = Arc::new(OnceLock::new());
        let mut output = io::BufWriter::new(FlushError(Vec::new()));
        let error = writer_loop(
            &config,
            &mut output,
            completion_rx,
            vec![release_tx],
            Arc::clone(&shutdown),
            Arc::new(Stats::default()),
            Arc::clone(&first_failure),
        )
        .unwrap_err();

        assert!(
            matches!(error, PipelineError::Runtime(ref message) if message == "fatal transform")
        );
        assert_eq!(output.get_ref().0, b"a\n");
        assert!(shutdown.load(Ordering::SeqCst));
        assert!(matches!(
            first_failure.get(),
            Some(RecordedFailure::Runtime(message)) if message == "fatal transform"
        ));
        let releases = release_rx.iter().flatten().collect::<Vec<_>>();
        assert_eq!(releases.len(), 3);
        assert_eq!(
            releases
                .iter()
                .map(|release| release.retained_bytes)
                .sum::<usize>(),
            6
        );
    }

    #[test]
    fn deferred_metadata_workers_preserve_order_and_release_source_storage() {
        for unordered in [false, true] {
            let mut arguments = vec![
                "--defer-json",
                "--project",
                "$meta.offset",
                "-f",
                "%o:%L:%s\\n",
            ];
            if unordered {
                arguments.push("--unordered");
            }
            let config = config(&arguments);
            assert!(config.needs_worker());
            assert_eq!(
                config
                    .transform
                    .projection
                    .as_ref()
                    .unwrap()
                    .input_dependency(),
                jx::InputDependency::Independent
            );
            let (work_tx, work_rx) = bounded(3);
            for (sequence, payload) in [Some(b"bad".to_vec()), None, Some(vec![])]
                .into_iter()
                .enumerate()
            {
                work_tx
                    .send(RecordBatch {
                        consumer: 0,
                        items: vec![WorkItem {
                            sequence: u64::try_from(sequence).unwrap(),
                            record: OwnedRecord {
                                partition: 0,
                                offset: i64::try_from(sequence).unwrap(),
                                timestamp: None,
                                key: None,
                                headers: vec![],
                                retained_bytes: payload.as_ref().map_or(0, Vec::len),
                                payload,
                            },
                        }],
                    })
                    .unwrap();
            }
            drop(work_tx);
            let (completion_tx, completion_rx) = bounded(3);
            worker_loop(
                &config,
                &config.transform.input_plan(),
                work_rx,
                completion_tx,
                Arc::new(Stats::default()),
                &AtomicBool::new(false),
            );
            let batches = completion_rx.iter().collect::<Vec<_>>();
            let (completion_tx, completion_rx) = bounded(3);
            for batch in batches.into_iter().rev() {
                completion_tx.send(batch).unwrap();
            }
            drop(completion_tx);
            let (release_tx, release_rx) = bounded(3);
            let mut output = Vec::new();
            writer_loop(
                &config,
                &mut output,
                completion_rx,
                vec![release_tx],
                Arc::new(AtomicBool::new(false)),
                Arc::new(Stats::default()),
                Arc::new(OnceLock::new()),
            )
            .unwrap();
            assert_eq!(
                output,
                if unordered {
                    b"2:0:\"2\"\n1:-1:\"1\"\n0:3:\"0\"\n".as_slice()
                } else {
                    b"0:3:\"0\"\n1:-1:\"1\"\n2:0:\"2\"\n"
                }
            );
            let releases = release_rx.iter().flatten().collect::<Vec<_>>();
            assert_eq!(releases.len(), 3);
            assert_eq!(
                releases
                    .iter()
                    .map(|release| release.retained_bytes)
                    .sum::<usize>(),
                3
            );
        }
    }

    #[test]
    fn unordered_writer_emits_completion_arrival_order() {
        let config = config(&["--unordered", "--drop-if", "false", "-f", "%o\\n"]);
        let (completion_tx, completion_rx) = bounded(2);
        let (release_tx, release_rx) = bounded(2);
        completion_tx
            .send(CompletionBatch {
                consumer: 0,
                items: vec![
                    completion(0, 1, 1, pass(b"b")),
                    completion(0, 0, 1, pass(b"a")),
                ],
            })
            .unwrap();
        drop(completion_tx);

        let mut output = Vec::new();
        writer_loop(
            &config,
            &mut output,
            completion_rx,
            vec![release_tx],
            Arc::new(AtomicBool::new(false)),
            Arc::new(Stats::default()),
            Arc::new(OnceLock::new()),
        )
        .unwrap();

        assert_eq!(output, b"1\n0\n");
        assert_eq!(release_rx.iter().flatten().count(), 2);
    }

    #[test]
    fn unordered_fatal_result_releases_all_storage_and_suppresses_later_output() {
        let config = config(&["--unordered", "--drop-if", "false", "-f", "%S:%s\\n"]);
        let (completion_tx, completion_rx) = bounded(1);
        let (release_tx, release_rx) = bounded(1);
        let mut dropped = completion(0, 5, 4, Action::Drop);
        dropped.spare_payload = Some(b"drop".to_vec());
        let mut tombstone = completion(0, 2, 6, Action::Tombstone);
        tombstone.spare_payload = Some(b"delete".to_vec());
        let mut fatal = fatal_completion(0, 0, 4);
        fatal.spare_payload = Some(b"fail".to_vec());
        completion_tx
            .send(CompletionBatch {
                consumer: 0,
                items: vec![
                    completion(0, 9, 1, pass(b"a")),
                    dropped,
                    tombstone,
                    fatal,
                    completion(0, 1, 8, Action::Project(b"late".to_vec())),
                ],
            })
            .unwrap();
        drop(completion_tx);

        let shutdown = Arc::new(AtomicBool::new(false));
        let mut output = Vec::new();
        let error = writer_loop(
            &config,
            &mut output,
            completion_rx,
            vec![release_tx],
            Arc::clone(&shutdown),
            Arc::new(Stats::default()),
            Arc::new(OnceLock::new()),
        )
        .unwrap_err();
        assert!(
            matches!(error, PipelineError::Runtime(ref message) if message == "fatal transform")
        );
        assert_eq!(output, b"1:a\n-1:\n");
        assert!(shutdown.load(Ordering::SeqCst));
        let releases = release_rx.iter().flatten().collect::<Vec<_>>();
        assert_eq!(releases.len(), 5);
        assert_eq!(
            releases
                .iter()
                .map(|release| release.retained_bytes)
                .sum::<usize>(),
            23
        );
        assert_eq!(
            releases
                .iter()
                .map(|release| release.payload.as_deref())
                .collect::<Vec<_>>(),
            vec![
                Some(b"a".as_slice()),
                Some(b"drop".as_slice()),
                Some(b"delete".as_slice()),
                Some(b"fail".as_slice()),
                Some(b"late".as_slice())
            ]
        );
    }

    #[test]
    fn thread_panic_records_the_first_failure_and_starts_shutdown() {
        let shutdown = Arc::new(AtomicBool::new(false));
        let first = Arc::new(OnceLock::new());
        assert!(
            guard_thread(&shutdown, &first, "Kafka poll thread", || panic!(
                "poller failure"
            ))
            .is_none()
        );
        assert!(shutdown.load(Ordering::SeqCst));
        assert!(matches!(
            first.get(),
            Some(RecordedFailure::Runtime(message)) if message == "Kafka poll thread panicked"
        ));

        record_failure(&first, &PipelineError::Runtime("later failure".to_owned()));
        assert!(matches!(
            first.get(),
            Some(RecordedFailure::Runtime(message)) if message == "Kafka poll thread panicked"
        ));
    }

    #[test]
    fn writer_panic_is_recorded_before_channel_teardown() {
        struct PanickingWriter;
        impl Write for PanickingWriter {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                panic!("writer failure")
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        for (arguments, prior_failure) in [
            (vec![], None),
            (vec!["--project", "$"], None),
            (vec!["--project", "$"], Some("earlier independent failure")),
        ] {
            let config = config(&arguments);
            let stats = Arc::new(Stats::default());
            let (work_tx, work_rx) = bounded(1);
            let (completion_tx, completion_rx) = bounded(1);
            let destination = if config.needs_worker() {
                Destination::Evaluate(work_tx.clone())
            } else {
                Destination::Write(completion_tx.clone(), false)
            };
            let mut buffer = PollerBuffer::new(0, destination);
            buffer
                .push(
                    OwnedRecord {
                        partition: 0,
                        offset: 0,
                        timestamp: None,
                        key: None,
                        headers: Vec::new(),
                        payload: Some(b"{}".to_vec()),
                        retained_bytes: 2,
                    },
                    0,
                    &stats,
                )
                .unwrap();
            buffer.flush(&stats).unwrap();
            drop(buffer);
            drop(work_tx);
            if config.needs_worker() {
                worker_loop(
                    &config,
                    &config.transform.input_plan(),
                    work_rx,
                    completion_tx.clone(),
                    Arc::clone(&stats),
                    &AtomicBool::new(false),
                );
            }
            drop(completion_tx);

            let (release_tx, release_rx) = bounded(1);
            let shutdown = Arc::new(AtomicBool::new(false));
            let first = Arc::new(OnceLock::new());
            if let Some(message) = prior_failure {
                runtime_failure(&first, &shutdown, message.to_owned());
            }
            let result = thread::scope(|scope| {
                let poller = scope.spawn(|| {
                    assert!(release_rx.recv().is_err());
                    runtime_failure(
                        &first,
                        &shutdown,
                        "completion release channel closed early".to_owned(),
                    );
                });
                let result = catch_unwind(AssertUnwindSafe(|| {
                    writer_loop(
                        &config,
                        &mut PanickingWriter,
                        completion_rx,
                        vec![release_tx],
                        Arc::clone(&shutdown),
                        stats,
                        Arc::clone(&first),
                    )
                }));
                // Force teardown's diagnostic before the caller's fallback panic
                // handler, reproducing the old post-unwind recording race.
                poller.join().unwrap();
                if result.is_err() {
                    runtime_failure(&first, &shutdown, "output writer panicked".to_owned());
                }
                result
            });
            assert!(shutdown.load(Ordering::SeqCst));
            assert!(
                matches!(first.get(), Some(RecordedFailure::Runtime(message))
                if message == prior_failure.unwrap_or("output writer panicked"))
            );
            assert!(matches!(result, Ok(Err(PipelineError::Runtime(message)))
                if message == "output writer panicked"));
        }
    }

    #[test]
    fn pass_storage_returns_only_after_the_writer_uses_the_original_bytes() {
        struct CheckingWriter<'a> {
            releases: &'a Receiver<Vec<Release>>,
            bytes: Vec<u8>,
        }
        impl Write for CheckingWriter<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                assert!(self.releases.is_empty());
                self.bytes.write(bytes)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let config = config(&["-f", "%s"]);
        let (completion_tx, completion_rx) = bounded(1);
        let (release_tx, release_rx) = bounded(1);
        let source = b"{ \"exact\" : 1 }\n";
        completion_tx
            .send(CompletionBatch {
                consumer: 0,
                items: vec![completion(0, 0, source.len(), pass(source))],
            })
            .unwrap();
        drop(completion_tx);
        let mut writer = CheckingWriter {
            releases: &release_rx,
            bytes: Vec::new(),
        };
        writer_loop(
            &config,
            &mut writer,
            completion_rx,
            vec![release_tx],
            Arc::new(AtomicBool::new(false)),
            Arc::new(Stats::default()),
            Arc::new(OnceLock::new()),
        )
        .unwrap();
        assert_eq!(writer.bytes, source);
        let releases = release_rx.iter().flatten().collect::<Vec<_>>();
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].retained_bytes, source.len());
        assert_eq!(releases[0].payload.as_deref(), Some(source.as_slice()));
    }

    #[test]
    fn transformed_drops_tombstones_and_fatal_records_return_storage_and_credit_once() {
        let mut config = config(&[
            "--drop-if",
            "id = 'drop'",
            "--tombstone-if",
            "id = 'delete'",
            "--project",
            "id = 'fail' ? $error('fail') : id",
            "-f",
            "%S:%s\\n",
        ]);
        config.limits.max_inflight_records = 5;
        config.limits.max_inflight_per_partition = 5;
        let input_plan = config.transform.input_plan();
        let (work_tx, work_rx) = bounded(1);
        let (completion_tx, completion_rx) = bounded(1);
        let (release_tx, release_rx) = bounded(1);
        let inputs = [
            Some(br#"{"id":"drop"}"#.as_slice()),
            Some(br#"{"id":"delete"}"#.as_slice()),
            Some(br#"{"id":"project"}"#.as_slice()),
            Some(br#"{"id":"fail"}"#.as_slice()),
            None,
        ];
        let mut admission = Admission::new(&[0], config.limits.max_inflight_per_partition);
        let shared = SharedAdmission::new(config.limits, None);
        let mut bytes = 0;
        let items = inputs
            .into_iter()
            .enumerate()
            .map(|(index, source)| {
                let retained_bytes = source.map_or(0, <[u8]>::len);
                bytes += retained_bytes;
                assert!(shared.try_reserve(retained_bytes));
                let sequence = admission.reserve(0).unwrap();
                WorkItem {
                    sequence,
                    record: OwnedRecord {
                        partition: 0,
                        offset: i64::try_from(index).unwrap(),
                        timestamp: None,
                        key: None,
                        headers: Vec::new(),
                        payload: source.map(|source| {
                            let mut buffer = Vec::with_capacity(128);
                            buffer.extend_from_slice(source);
                            buffer
                        }),
                        retained_bytes,
                    },
                }
            })
            .collect();
        work_tx.send(RecordBatch { consumer: 0, items }).unwrap();
        drop(work_tx);
        worker_loop(
            &config,
            &input_plan,
            work_rx,
            completion_tx,
            Arc::new(Stats::default()),
            &AtomicBool::new(false),
        );
        let mut output = Vec::new();
        let shutdown = Arc::new(AtomicBool::new(false));
        assert!(
            writer_loop(
                &config,
                &mut output,
                completion_rx,
                vec![release_tx],
                Arc::clone(&shutdown),
                Arc::new(Stats::default()),
                Arc::new(OnceLock::new())
            )
            .is_err()
        );
        assert_eq!(output, b"-1:\n9:\"project\"\n");
        assert!(shutdown.load(Ordering::SeqCst));
        let releases = release_rx.iter().flatten().collect::<Vec<_>>();
        assert_eq!(releases.len(), 5);
        assert_eq!(
            releases
                .iter()
                .filter(|release| release.payload.is_some())
                .count(),
            4
        );
        assert_eq!(
            releases
                .iter()
                .map(|release| release.retained_bytes)
                .sum::<usize>(),
            bytes
        );
        release_batch(
            &mut admission,
            &shared,
            &mut PayloadBuffers::new(config.limits),
            releases,
        )
        .unwrap();
        assert_eq!(admission.total_records, 0);
        assert!(shared.try_reserve(config.limits.max_inflight_bytes));
        for _ in 1..5 {
            assert!(shared.try_reserve(0));
        }
        assert!(!shared.try_reserve(0));
    }

    #[test]
    fn cancellation_output_failure_and_ordering_gaps_release_payload_storage() {
        struct BrokenPipe;
        impl Write for BrokenPipe {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        for (cancelled, sequence) in [(false, 0), (true, 0), (false, 1)] {
            let config = config(&["--drop-if", "false", "-f", "%s"]);
            let (completion_tx, completion_rx) = bounded(1);
            let (release_tx, release_rx) = bounded(1);
            completion_tx
                .send(CompletionBatch {
                    consumer: 0,
                    items: vec![completion(0, sequence, 4, pass(b"data"))],
                })
                .unwrap();
            drop(completion_tx);
            let first = Arc::new(OnceLock::new());
            let shutdown = Arc::new(AtomicBool::new(cancelled));
            if cancelled {
                thread_start_failure(&first, &shutdown, "poller", io::Error::other("cancelled"));
            }
            assert!(
                writer_loop(
                    &config,
                    &mut BrokenPipe,
                    completion_rx,
                    vec![release_tx],
                    shutdown,
                    Arc::new(Stats::default()),
                    first
                )
                .is_err()
            );
            let releases = release_rx.iter().flatten().collect::<Vec<_>>();
            assert_eq!(releases.len(), 1);
            assert_eq!(releases[0].payload.as_deref(), Some(b"data".as_slice()));
        }
    }

    #[test]
    fn worker_loop_skips_evaluation_when_writer_aborted() {
        let config = config(&["--drop-if", "$error('must not evaluate')"]);
        let input_plan = config.transform.input_plan();
        let (work_tx, work_rx) = bounded(1);
        let (completion_tx, completion_rx) = bounded(1);
        work_tx
            .send(RecordBatch {
                consumer: 0,
                items: vec![WorkItem {
                    sequence: 0,
                    record: OwnedRecord {
                        partition: 0,
                        offset: 0,
                        timestamp: None,
                        key: None,
                        headers: Vec::new(),
                        payload: Some(b"{}".to_vec()),
                        retained_bytes: 2,
                    },
                }],
            })
            .unwrap();
        drop(work_tx);
        worker_loop(
            &config,
            &input_plan,
            work_rx,
            completion_tx,
            Arc::new(Stats::default()),
            &AtomicBool::new(true),
        );
        let batch = completion_rx.recv().unwrap();
        assert_eq!(batch.items.len(), 1);
        assert!(matches!(
            batch.items[0].outcome,
            CompletionOutcome::Action(Action::Drop)
        ));
    }
}
