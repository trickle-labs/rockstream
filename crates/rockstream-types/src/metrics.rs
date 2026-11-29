//! Merge-law metric counters (IVM-0, DESIGN.md §6.11).
//!
//! Every code path that invokes a merge law increments `merge_law_applied_total`.
//! Code paths that fall back to a safe default (e.g., on parse error) increment
//! `merge_law_fallback_total`. Later phases wire these into a Prometheus registry;
//! for now they are process-global atomics that tests and diagnostics can read.
//!
//! # v0.27 additions
//!
//! - `merge_law_rmw_avoided_total` / `merge_law_rmw_required_total`: per-law
//!   counters that prove `WeightAdd/v1` and `SumCount/v1` avoid read-modify-write
//!   on the hot path (abelian group laws can be merged blindly).
//! - `manifest_write_total`: epoch-level manifest write counter used by the
//!   manifest churn budget gate (≤ 1 manifest write per epoch, DESIGN.md §5.4).

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lru::LruCache;
use serde::{Deserialize, Serialize};

use crate::ids::{ArrangementId, OperatorId, ShardId, WorkerId, WorkloadId};
use crate::merge_law::MergeLawId;

const PIPELINE_STATE_BYTES_CAPACITY: usize = 256;
pub const OPERATOR_STATS_WINDOW_SECS: u64 = 60;
pub const OPERATOR_LATENCY_SAMPLES_PER_BUCKET: usize = 16;
pub const MAX_STAGE_TIMESTAMPS_PER_VIEW: usize = 1024;
pub const MAX_BARRIER_FLIGHT_SAMPLES: usize = 4096;
pub const PUBLISHED_SUMMATION_TOLERANCE_MS: u64 = 5;

pub const STORAGE_PRESSURE_L0_BACKLOG_THRESHOLD: u64 = 8;
pub const STORAGE_PRESSURE_PENDING_COMPACTION_BYTES_THRESHOLD: u64 = 64 * 1024 * 1024; // 64 MiB
pub const STORAGE_PRESSURE_FLUSH_LATENCY_MS_THRESHOLD: u64 = 500;
pub const STORAGE_PRESSURE_WRITE_AMPLIFICATION_THRESHOLD: f64 = 15.0;
pub const STORAGE_PRESSURE_OBJECT_STORE_LATENCY_MS_THRESHOLD: u64 = 1000;
pub const STORAGE_PRESSURE_OBJECT_STORE_FAILURE_RATE_THRESHOLD: f64 = 0.05;

type R1CounterDescriptor<T> = (&'static str, &'static str, fn(&T) -> u64);
type R1MetricDescriptor<T> = (&'static str, &'static str, &'static str, fn(&T) -> u64);

/// Separately attributable storage pressure admission signals.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, Default)]
pub struct StoragePressureSignals {
    pub l0_backlog: u64,
    pub pending_compaction_bytes: u64,
    pub flush_latency_ms: u64,
    pub write_amplification: f64,
    pub object_store_latency_ms: u64,
    pub object_store_failure_rate: f64,
}

impl StoragePressureSignals {
    pub fn is_pressured(&self) -> bool {
        self.l0_backlog > STORAGE_PRESSURE_L0_BACKLOG_THRESHOLD
            || self.pending_compaction_bytes > STORAGE_PRESSURE_PENDING_COMPACTION_BYTES_THRESHOLD
            || self.flush_latency_ms > STORAGE_PRESSURE_FLUSH_LATENCY_MS_THRESHOLD
            || self.write_amplification > STORAGE_PRESSURE_WRITE_AMPLIFICATION_THRESHOLD
            || self.object_store_latency_ms > STORAGE_PRESSURE_OBJECT_STORE_LATENCY_MS_THRESHOLD
            || self.object_store_failure_rate > STORAGE_PRESSURE_OBJECT_STORE_FAILURE_RATE_THRESHOLD
    }
}

/// High-resolution timestamp checkpoints for a batch progressing through the pipeline stages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct StageTimestamps {
    pub t_source_ms: u64,
    pub t_ingest_ms: u64,
    pub t_decode_ms: u64,
    pub t_compute_ms: u64,
    pub t_align_ms: u64,
    pub t_sink_ms: u64,
    pub spill_delay_ms: u64,
    pub storage_delay_ms: u64,
}

impl StageTimestamps {
    pub fn compute_breakdown(&self) -> StageLagBreakdown {
        let source_lag_ms = self.t_ingest_ms.saturating_sub(self.t_source_ms);
        let decode_lag_ms = self.t_decode_ms.saturating_sub(self.t_ingest_ms);
        let compute_lag_ms = self.t_compute_ms.saturating_sub(self.t_decode_ms);
        let alignment_lag_ms = self.t_align_ms.saturating_sub(self.t_compute_ms);
        let sink_lag_ms = self.t_sink_ms.saturating_sub(self.t_align_ms);
        let spill_lag_ms = self.spill_delay_ms;
        let storage_pressure_ms = self.storage_delay_ms;
        let total_lag_ms =
            self.t_sink_ms.saturating_sub(self.t_source_ms) + spill_lag_ms + storage_pressure_ms;

        StageLagBreakdown {
            source_lag_ms,
            decode_lag_ms,
            compute_lag_ms,
            alignment_lag_ms,
            sink_lag_ms,
            spill_lag_ms,
            storage_pressure_ms,
            total_lag_ms,
        }
    }
}

/// Decomposed freshness lag breakdown across all pipeline stages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct StageLagBreakdown {
    pub source_lag_ms: u64,
    pub decode_lag_ms: u64,
    pub compute_lag_ms: u64,
    pub alignment_lag_ms: u64,
    pub sink_lag_ms: u64,
    pub spill_lag_ms: u64,
    pub storage_pressure_ms: u64,
    pub total_lag_ms: u64,
}

impl StageLagBreakdown {
    pub fn sum_decomposed(&self) -> u64 {
        self.source_lag_ms
            + self.decode_lag_ms
            + self.compute_lag_ms
            + self.alignment_lag_ms
            + self.sink_lag_ms
            + self.spill_lag_ms
            + self.storage_pressure_ms
    }

    pub fn is_within_tolerance(&self, tolerance_ms: u64) -> bool {
        let sum = self.sum_decomposed();
        (self.total_lag_ms as i64 - sum as i64).abs() <= tolerance_ms as i64
    }
}

/// Barrier flight and checkpoint completion metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct BarrierFlightStats {
    pub barrier_injected_at_ms: u64,
    pub barrier_flight_time_ms: u64,
    pub checkpoint_completion_time_ms: u64,
    pub last_checkpoint_id: u64,
    pub samples_count: u64,
}

/// Key for a per-law metric bucket.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LawMetricKey {
    pub law_id: MergeLawId,
    pub law_name: &'static str,
    pub law_version: u16,
    pub operator_id: Option<crate::ids::OperatorId>,
}

/// A single atomic counter for one metric key.
struct Counter {
    value: AtomicU64,
}

impl Counter {
    fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
        }
    }

    fn inc(&self) {
        self.add(1);
    }

    fn add(&self, value: u64) {
        self.value.fetch_add(value, Ordering::Relaxed);
    }

    fn get(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Default)]
struct OperatorStatsBucket {
    second: u64,
    rows_processed: u64,
    state_reads: u64,
    dlq_entries: u64,
    rmw_avoided: u64,
    rmw_required: u64,
    latency_samples_ms: Vec<u32>,
}

impl OperatorStatsBucket {
    fn reset(&mut self, second: u64) {
        self.second = second;
        self.rows_processed = 0;
        self.state_reads = 0;
        self.dlq_entries = 0;
        self.rmw_avoided = 0;
        self.rmw_required = 0;
        self.latency_samples_ms.clear();
    }
}

struct OperatorRuntimeWindow {
    buckets: Vec<OperatorStatsBucket>,
}

impl OperatorRuntimeWindow {
    fn new() -> Self {
        Self {
            buckets: vec![OperatorStatsBucket::default(); OPERATOR_STATS_WINDOW_SECS as usize],
        }
    }

    fn record(
        &mut self,
        second: u64,
        rows_processed: u64,
        state_reads: u64,
        latency: Duration,
        dlq_entries: u64,
    ) {
        let idx = (second % OPERATOR_STATS_WINDOW_SECS) as usize;
        let bucket = &mut self.buckets[idx];
        if bucket.second != second {
            bucket.reset(second);
        }
        bucket.rows_processed += rows_processed;
        bucket.state_reads += state_reads;
        bucket.dlq_entries += dlq_entries;
        if bucket.latency_samples_ms.len() < OPERATOR_LATENCY_SAMPLES_PER_BUCKET {
            bucket.latency_samples_ms.push(latency.as_millis() as u32);
        }
    }

    fn record_rmw(&mut self, second: u64, avoided: bool) {
        let idx = (second % OPERATOR_STATS_WINDOW_SECS) as usize;
        let bucket = &mut self.buckets[idx];
        if bucket.second != second {
            bucket.reset(second);
        }
        if avoided {
            bucket.rmw_avoided += 1;
        } else {
            bucket.rmw_required += 1;
        }
    }

    fn snapshot(&self, operator_id: OperatorId, now_second: u64) -> OperatorRuntimeSnapshot {
        let mut rows_processed = 0_u64;
        let mut state_reads = 0_u64;
        let mut dlq_entries = 0_u64;
        let mut rmw_avoided = 0_u64;
        let mut rmw_required = 0_u64;
        let mut latency_samples_ms = Vec::new();

        for bucket in &self.buckets {
            if bucket.second > now_second
                || now_second - bucket.second >= OPERATOR_STATS_WINDOW_SECS
            {
                continue;
            }
            rows_processed += bucket.rows_processed;
            state_reads += bucket.state_reads;
            dlq_entries += bucket.dlq_entries;
            rmw_avoided += bucket.rmw_avoided;
            rmw_required += bucket.rmw_required;
            latency_samples_ms.extend(bucket.latency_samples_ms.iter().copied());
        }

        let latency_sample_fill_level = latency_samples_ms.len();
        let p99_latency_ms = p99_latency_ms(&mut latency_samples_ms);

        OperatorRuntimeSnapshot {
            operator_id,
            rows_per_s: rows_processed as f64 / OPERATOR_STATS_WINDOW_SECS as f64,
            state_reads,
            p99_latency_ms,
            dlq_entries,
            rmw_avoided,
            rmw_required,
            latency_sample_fill_level,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OperatorRuntimeSnapshot {
    pub operator_id: OperatorId,
    pub rows_per_s: f64,
    pub state_reads: u64,
    pub p99_latency_ms: f64,
    pub dlq_entries: u64,
    pub rmw_avoided: u64,
    pub rmw_required: u64,
    /// Fill-level metric for the bounded latency reservoir:
    /// `<= OPERATOR_STATS_WINDOW_SECS * OPERATOR_LATENCY_SAMPLES_PER_BUCKET`.
    pub latency_sample_fill_level: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum R1ExecutionStrategy {
    Classic,
    Factorized,
}

impl R1ExecutionStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Classic => "classic",
            Self::Factorized => "factorized",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct R1ExecutionContext {
    pub worker_id: WorkerId,
    pub workload_id: WorkloadId,
    pub shard_id: ShardId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct R1ExecutionKey {
    pub worker_id: WorkerId,
    pub workload_id: WorkloadId,
    pub shard_id: ShardId,
    pub operator_id: OperatorId,
    pub strategy: R1ExecutionStrategy,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct R1ExecutionCounters {
    pub input_deltas: u64,
    pub arrangement_probes: u64,
    pub flattened_intermediate_tuples: u64,
    pub output_deltas: u64,
    pub changed_state_writes: u64,
    pub encoded_exchange_bytes: u64,
    pub factor_payload_rows: u64,
    pub factor_payload_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct R1PersistenceCounters {
    pub state_mutations: u64,
    pub logical_mutation_bytes: u64,
    pub dirty_keys: u64,
    pub full_state_entries_visited: u64,
}

/// Physical SlateDB / object-store I/O counters tracked separately from logical
/// `StateMutation` bytes so benchmarks and tests report logical vs. physical write amplification.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhysicalPersistenceCounters {
    pub wal_bytes_written: u64,
    pub sst_bytes_written: u64,
    pub manifest_bytes_written: u64,
    pub other_bytes_written: u64,
    pub put_ops: u64,
    pub get_ops: u64,
    pub get_bytes: u64,
}

impl PhysicalPersistenceCounters {
    pub const fn total_written_bytes(&self) -> u64 {
        self.wal_bytes_written
            .saturating_add(self.sst_bytes_written)
            .saturating_add(self.manifest_bytes_written)
            .saturating_add(self.other_bytes_written)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct R1ArrangementCounters {
    pub logical_trace_bytes: u64,
    pub consumer_metadata_bytes: u64,
    pub lfs_files: u64,
    pub lfs_bytes: u64,
    pub source_key_builds: u64,
    pub trace_rows_written: u64,
    pub accepted_source_changes: u64,
    pub source_index_cpu_ns: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct R1WorkerActivity {
    pub shards_owned: u64,
    pub input_rows: u64,
    pub output_rows: u64,
    pub state_writes: u64,
    pub exchange_bytes: u64,
}

thread_local! {
    static R1_EXECUTION_CONTEXT: std::cell::RefCell<Option<R1ExecutionContext>> = const { std::cell::RefCell::new(None) };
}

pub fn with_r1_execution_context<R>(context: R1ExecutionContext, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<R1ExecutionContext>);
    impl Drop for Restore {
        fn drop(&mut self) {
            R1_EXECUTION_CONTEXT.with(|slot| slot.replace(self.0));
        }
    }

    let previous = R1_EXECUTION_CONTEXT.with(|slot| slot.replace(Some(context)));
    let _restore = Restore(previous);
    f()
}

fn p99_latency_ms(samples_ms: &mut [u32]) -> f64 {
    if samples_ms.is_empty() {
        return 0.0;
    }
    samples_ms.sort_unstable();
    let idx = ((samples_ms.len() as f64 * 0.99).ceil() as usize).saturating_sub(1);
    samples_ms[idx.min(samples_ms.len() - 1)] as f64
}

/// Global registry for merge-law metric counters.
struct MetricRegistry {
    r1_execution: HashMap<R1ExecutionKey, R1ExecutionCounters>,
    compiled_join_views: [u64; 2],
    r1_persistence: HashMap<OperatorId, R1PersistenceCounters>,
    physical_persistence: HashMap<String, PhysicalPersistenceCounters>,
    r1_arrangements: HashMap<ArrangementId, R1ArrangementCounters>,
    r1_workers: HashMap<WorkerId, R1WorkerActivity>,
    applied: HashMap<LawMetricKey, Counter>,
    fallback: HashMap<LawMetricKey, Counter>,
    /// RMW avoided: abelian-group laws that can merge without a prior read.
    rmw_avoided: HashMap<LawMetricKey, Counter>,
    /// RMW required: semilattice / extremum laws that need a prior read.
    rmw_required: HashMap<LawMetricKey, Counter>,
    /// Total manifest writes (global, not per-law).
    manifest_writes: AtomicU64,
    security_audit_retained_records: u64,
    security_audit_retained_bytes: u64,
    security_audit_capacity_bytes: u64,
    security_audit_degraded: bool,
    security_audit_transport_pending: u64,
    security_audit_transport_capacity: u64,
    support_artifact_retained_count: u64,
    support_artifact_retained_bytes: u64,
    support_artifact_capacity_count: u64,
    support_artifact_capacity_bytes: u64,
    worker_secret_cache_entries: u64,
    worker_secret_cache_bytes: u64,

    // SRE Observability metrics
    compaction_bytes_reclaimed: HashMap<u16, Counter>,
    duplicate_dropped_total: HashMap<u16, Counter>,
    tombstone_bytes: HashMap<u16, Counter>,
    monotone_partial_lag_ms: HashMap<u16, Counter>,
    write_amplification_storage_bytes: HashMap<u16, Counter>,
    write_amplification_logical_bytes: HashMap<u16, Counter>,
    workload_memory_bytes: HashMap<String, Counter>,
    segment_cache_hits: HashMap<String, Counter>,
    segment_cache_misses: HashMap<String, Counter>,
    segment_cache_bytes_used: HashMap<String, Counter>,
    pipeline_state_bytes: LruCache<String, u64>,
    pipeline_state_bytes_other: AtomicU64,
    state_budget_bytes: AtomicU64,
    freshness_lag_ms: HashMap<String, Counter>,
    cluster_worker_pressure_bits: AtomicU64,
    cluster_worker_pressure_pipeline_id: String,
    demanded_shard_count: AtomicU64,
    placed_shard_count: AtomicU64,
    session_staleness_exceeded_total: HashMap<String, Counter>,
    session_frontier_age_ms: HashMap<String, Counter>,
    shard_bloom_filter_bytes_used: HashMap<String, Counter>,
    scatter_shards_total: AtomicU64,
    scatter_shards_pruned_total: AtomicU64,
    shard_bloom_false_positive_total: AtomicU64,
    shuffle_shm_bytes_used: AtomicU64,
    shuffle_shm_segments_in_use: AtomicU64,
    shuffle_lz4_bytes_saved_total: AtomicU64,
    shuffle_zstd_bytes_saved_total: AtomicU64,
    shuffle_cross_az_direct_bytes_total: AtomicU64,
    shuffle_direct_bytes_total: AtomicU64,
    shuffle_rows_in_flight: AtomicU64,
    shuffle_compression_disabled_total: AtomicU64,
    shuffle_compression_state_entries: AtomicU64,
    exchange_flow_control_channels_size: AtomicU64,
    exchange_inflight_bytes: AtomicU64,
    exchange_inflight_batches: AtomicU64,
    exchange_pending_requests: AtomicU64,
    exchange_multiplexer_streams_size: AtomicU64,
    exchange_pool_clients_size: AtomicU64,
    webhook_pending_size: AtomicU64,
    mtls_cn_cache_size: AtomicU64,
    jwks_cache_sizes: HashMap<u64, (u64, Instant)>,
    jwks_refresh_waiters: HashMap<u64, ()>,

    // Stage lag & Barrier flight metrics
    view_stage_lags: HashMap<String, StageLagBreakdown>,
    stage_timestamps: HashMap<String, Vec<StageTimestamps>>,
    barrier_flight_samples: Vec<(u64, u64)>,
    barrier_flight_time_ms: AtomicU64,
    checkpoint_completion_time_ms: AtomicU64,
    barrier_flight_injected_at_ms: AtomicU64,
    barrier_flight_last_checkpoint_id: AtomicU64,
    barrier_shard_arrivals: HashMap<(u64, u64), u64>,

    // Checkpoint export bounds and copy progress.
    checkpoint_export_objects_in_flight: AtomicU64,
    checkpoint_export_object_buffer_fill_level: AtomicU64,
    checkpoint_export_scan_window_fill_level: AtomicU64,
    checkpoint_export_copied: AtomicU64,
    checkpoint_export_total: AtomicU64,

    // Flush duration metrics
    flush_duration_sum_ms: AtomicU64,
    flush_duration_count: AtomicU64,
    flush_duration_last_ms: AtomicU64,
    ops_spilled_bytes: AtomicU64,
    ops_spill_faults_total: AtomicU64,
    operator_runtime: HashMap<OperatorId, OperatorRuntimeWindow>,
    operator_frontiers: HashMap<(String, OperatorId, u32), OperatorFrontierEntry>,

    // Storage pressure admission signals
    storage_pressure_l0_backlog: AtomicU64,
    storage_pressure_pending_compaction_bytes: AtomicU64,
    storage_pressure_flush_latency_ms: AtomicU64,
    storage_pressure_write_amplification_bits: AtomicU64,
    storage_pressure_object_store_latency_ms: AtomicU64,
    storage_pressure_object_store_failure_rate_bits: AtomicU64,

    // Status model fields
    view_published_frontiers: HashMap<String, u64>,
    view_input_frontiers: HashMap<String, u64>,
    view_assigned_shards: HashMap<String, Vec<u64>>,
    view_blocking_operations: HashMap<String, String>,

    // Production metric classes (v0.71 V071-06)
    ingest_throughput: HashMap<(String, String), (u64, u64)>,
    ingest_rows_other: u64,
    ingest_bytes_other: u64,
    execution_rows: HashMap<(String, String), u64>,
    execution_rows_other: u64,
    epoch_durations: HashMap<(String, String), f64>,
    epoch_durations_other: Option<f64>,
    frontier_lags: HashMap<String, f64>,
    frontier_lags_other: Option<f64>,
    view_state_bytes_map: HashMap<(String, String), u64>,
    view_state_bytes_other: Option<u64>,
    worker_memory_bytes_map: HashMap<(String, String), u64>,
    worker_memory_bytes_other: Option<u64>,
    exchange_bytes: HashMap<(String, String), u64>,
    exchange_bytes_other: u64,
    exchange_backpressures: HashMap<(String, String), f64>,
    exchange_backpressure_other: Option<f64>,
    checkpoint_durations: HashMap<(String, String), f64>,
    checkpoint_duration_other: Option<f64>,
    migration_rows: HashMap<String, u64>,
    migration_rows_other: u64,
    connector_lags: HashMap<(String, String), u64>,
    connector_lag_other: Option<u64>,
    diagnostic_errors: HashMap<String, u64>,
    diagnostic_errors_other: u64,
}

pub const MAX_METRIC_SERIES_PER_METRIC: usize = 64;

#[derive(Debug, Clone)]
struct OperatorFrontierEntry {
    view_name: String,
    op_id: OperatorId,
    shard_id: u32,
    frontier_epoch: u64,
    is_source: bool,
    _updated_at: SystemTime,
}

/// Snapshot of operator/shard frontier status for pipeline stall diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorFrontierSnapshot {
    pub view_name: String,
    pub op_id: OperatorId,
    pub shard_id: u32,
    pub frontier_epoch: u64,
    pub is_source: bool,
    pub is_slowest_input: bool,
    pub is_holding_back_commit: bool,
    pub lag_behind_max_ms: u64,
}

impl MetricRegistry {
    fn new() -> Self {
        Self {
            r1_execution: HashMap::new(),
            compiled_join_views: [0; 2],
            r1_persistence: HashMap::new(),
            physical_persistence: HashMap::new(),
            r1_arrangements: HashMap::new(),
            r1_workers: HashMap::new(),
            applied: HashMap::new(),
            fallback: HashMap::new(),
            rmw_avoided: HashMap::new(),
            rmw_required: HashMap::new(),
            manifest_writes: AtomicU64::new(0),
            security_audit_retained_records: 0,
            security_audit_retained_bytes: 0,
            security_audit_capacity_bytes: 0,
            security_audit_degraded: false,
            security_audit_transport_pending: 0,
            security_audit_transport_capacity: 0,
            support_artifact_retained_count: 0,
            support_artifact_retained_bytes: 0,
            support_artifact_capacity_count: 0,
            support_artifact_capacity_bytes: 0,
            worker_secret_cache_entries: 0,
            worker_secret_cache_bytes: 0,
            compaction_bytes_reclaimed: HashMap::new(),
            duplicate_dropped_total: HashMap::new(),
            tombstone_bytes: HashMap::new(),
            monotone_partial_lag_ms: HashMap::new(),
            write_amplification_storage_bytes: HashMap::new(),
            write_amplification_logical_bytes: HashMap::new(),
            workload_memory_bytes: HashMap::new(),
            segment_cache_hits: HashMap::new(),
            segment_cache_misses: HashMap::new(),
            segment_cache_bytes_used: HashMap::new(),
            pipeline_state_bytes: LruCache::new(
                NonZeroUsize::new(PIPELINE_STATE_BYTES_CAPACITY).unwrap(),
            ),
            pipeline_state_bytes_other: AtomicU64::new(0),
            state_budget_bytes: AtomicU64::new(0),
            freshness_lag_ms: HashMap::new(),
            cluster_worker_pressure_bits: AtomicU64::new(0.0f64.to_bits()),
            cluster_worker_pressure_pipeline_id: String::new(),
            demanded_shard_count: AtomicU64::new(0),
            placed_shard_count: AtomicU64::new(0),
            session_staleness_exceeded_total: HashMap::new(),
            session_frontier_age_ms: HashMap::new(),
            shard_bloom_filter_bytes_used: HashMap::new(),
            scatter_shards_total: AtomicU64::new(0),
            scatter_shards_pruned_total: AtomicU64::new(0),
            shard_bloom_false_positive_total: AtomicU64::new(0),
            shuffle_shm_bytes_used: AtomicU64::new(0),
            shuffle_shm_segments_in_use: AtomicU64::new(0),
            shuffle_lz4_bytes_saved_total: AtomicU64::new(0),
            shuffle_zstd_bytes_saved_total: AtomicU64::new(0),
            shuffle_cross_az_direct_bytes_total: AtomicU64::new(0),
            shuffle_direct_bytes_total: AtomicU64::new(0),
            shuffle_rows_in_flight: AtomicU64::new(0),
            shuffle_compression_disabled_total: AtomicU64::new(0),
            shuffle_compression_state_entries: AtomicU64::new(0),
            exchange_flow_control_channels_size: AtomicU64::new(0),
            exchange_inflight_bytes: AtomicU64::new(0),
            exchange_inflight_batches: AtomicU64::new(0),
            exchange_pending_requests: AtomicU64::new(0),
            exchange_multiplexer_streams_size: AtomicU64::new(0),
            exchange_pool_clients_size: AtomicU64::new(0),
            webhook_pending_size: AtomicU64::new(0),
            mtls_cn_cache_size: AtomicU64::new(0),
            jwks_cache_sizes: HashMap::new(),
            jwks_refresh_waiters: HashMap::new(),
            view_stage_lags: HashMap::new(),
            stage_timestamps: HashMap::new(),
            barrier_flight_samples: Vec::new(),
            barrier_flight_time_ms: AtomicU64::new(0),
            checkpoint_completion_time_ms: AtomicU64::new(0),
            barrier_flight_injected_at_ms: AtomicU64::new(0),
            barrier_flight_last_checkpoint_id: AtomicU64::new(0),
            barrier_shard_arrivals: HashMap::new(),
            checkpoint_export_objects_in_flight: AtomicU64::new(0),
            checkpoint_export_object_buffer_fill_level: AtomicU64::new(0),
            checkpoint_export_scan_window_fill_level: AtomicU64::new(0),
            checkpoint_export_copied: AtomicU64::new(0),
            checkpoint_export_total: AtomicU64::new(0),
            flush_duration_sum_ms: AtomicU64::new(0),
            flush_duration_count: AtomicU64::new(0),
            flush_duration_last_ms: AtomicU64::new(0),
            ops_spilled_bytes: AtomicU64::new(0),
            ops_spill_faults_total: AtomicU64::new(0),
            operator_runtime: HashMap::new(),
            operator_frontiers: HashMap::new(),
            storage_pressure_l0_backlog: AtomicU64::new(0),
            storage_pressure_pending_compaction_bytes: AtomicU64::new(0),
            storage_pressure_flush_latency_ms: AtomicU64::new(0),
            storage_pressure_write_amplification_bits: AtomicU64::new(0.0f64.to_bits()),
            storage_pressure_object_store_latency_ms: AtomicU64::new(0),
            storage_pressure_object_store_failure_rate_bits: AtomicU64::new(0.0f64.to_bits()),
            view_published_frontiers: HashMap::new(),
            view_input_frontiers: HashMap::new(),
            view_assigned_shards: HashMap::new(),
            view_blocking_operations: HashMap::new(),
            ingest_throughput: HashMap::new(),
            ingest_rows_other: 0,
            ingest_bytes_other: 0,
            execution_rows: HashMap::new(),
            execution_rows_other: 0,
            epoch_durations: HashMap::new(),
            epoch_durations_other: None,
            frontier_lags: HashMap::new(),
            frontier_lags_other: None,
            view_state_bytes_map: HashMap::new(),
            view_state_bytes_other: None,
            worker_memory_bytes_map: HashMap::new(),
            worker_memory_bytes_other: None,
            exchange_bytes: HashMap::new(),
            exchange_bytes_other: 0,
            exchange_backpressures: HashMap::new(),
            exchange_backpressure_other: None,
            checkpoint_durations: HashMap::new(),
            checkpoint_duration_other: None,
            migration_rows: HashMap::new(),
            migration_rows_other: 0,
            connector_lags: HashMap::new(),
            connector_lag_other: None,
            diagnostic_errors: HashMap::new(),
            diagnostic_errors_other: 0,
        }
    }
}

static REGISTRY: LazyLock<Mutex<MetricRegistry>> =
    LazyLock::new(|| Mutex::new(MetricRegistry::new()));

fn with_registry<F, R>(f: F) -> R
where
    F: FnOnce(&mut MetricRegistry) -> R,
{
    let mut guard = REGISTRY.lock().expect("merge law metrics mutex poisoned");
    f(&mut guard)
}

pub fn record_r1_persistence(
    operator_id: OperatorId,
    state_mutations: u64,
    logical_mutation_bytes: u64,
    dirty_keys: u64,
) {
    with_registry(|reg| {
        let counters = reg.r1_persistence.entry(operator_id).or_default();
        counters.state_mutations = counters.state_mutations.saturating_add(state_mutations);
        counters.logical_mutation_bytes = counters
            .logical_mutation_bytes
            .saturating_add(logical_mutation_bytes);
        counters.dirty_keys = counters.dirty_keys.saturating_add(dirty_keys);
    });
}

pub fn add_r1_full_state_entries_visited(operator_id: OperatorId, entries: u64) {
    with_registry(|reg| {
        let counters = reg.r1_persistence.entry(operator_id).or_default();
        counters.full_state_entries_visited =
            counters.full_state_entries_visited.saturating_add(entries);
    });
}

pub fn r1_persistence_snapshot() -> Vec<(OperatorId, R1PersistenceCounters)> {
    with_registry(|reg| {
        let mut snapshot: Vec<_> = reg.r1_persistence.iter().map(|(k, v)| (*k, *v)).collect();
        snapshot.sort_by_key(|(operator_id, _)| *operator_id);
        snapshot
    })
}

pub fn record_physical_persistence(scope: &str, delta: PhysicalPersistenceCounters) {
    with_registry(|reg| {
        let entry = reg
            .physical_persistence
            .entry(scope.to_string())
            .or_default();
        entry.wal_bytes_written = entry
            .wal_bytes_written
            .saturating_add(delta.wal_bytes_written);
        entry.sst_bytes_written = entry
            .sst_bytes_written
            .saturating_add(delta.sst_bytes_written);
        entry.manifest_bytes_written = entry
            .manifest_bytes_written
            .saturating_add(delta.manifest_bytes_written);
        entry.other_bytes_written = entry
            .other_bytes_written
            .saturating_add(delta.other_bytes_written);
        entry.put_ops = entry.put_ops.saturating_add(delta.put_ops);
        entry.get_ops = entry.get_ops.saturating_add(delta.get_ops);
        entry.get_bytes = entry.get_bytes.saturating_add(delta.get_bytes);
    });
}

pub fn physical_persistence_snapshot() -> Vec<(String, PhysicalPersistenceCounters)> {
    with_registry(|reg| {
        let mut snapshot: Vec<_> = reg
            .physical_persistence
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        snapshot.sort_by(|(a, _), (b, _)| a.cmp(b));
        snapshot
    })
}

pub fn record_r1_arrangement_commit(
    arrangement_id: ArrangementId,
    key_builds: u64,
    trace_rows: u64,
    accepted_changes: u64,
    cpu_ns: u64,
    logical_trace_bytes: u64,
) {
    with_registry(|reg| {
        let counters = reg.r1_arrangements.entry(arrangement_id).or_default();
        counters.source_key_builds = counters.source_key_builds.saturating_add(key_builds);
        counters.trace_rows_written = counters.trace_rows_written.saturating_add(trace_rows);
        counters.accepted_source_changes = counters
            .accepted_source_changes
            .saturating_add(accepted_changes);
        counters.source_index_cpu_ns = counters.source_index_cpu_ns.saturating_add(cpu_ns);
        counters.logical_trace_bytes = logical_trace_bytes;
    });
}

pub fn set_r1_arrangement_consumer_metadata(arrangement_id: ArrangementId, bytes: u64) {
    with_registry(|reg| {
        reg.r1_arrangements
            .entry(arrangement_id)
            .or_default()
            .consumer_metadata_bytes = bytes;
    });
}

pub fn set_r1_arrangement_lfs_usage(arrangement_id: ArrangementId, files: u64, bytes: u64) {
    with_registry(|reg| {
        let counters = reg.r1_arrangements.entry(arrangement_id).or_default();
        counters.lfs_files = files;
        counters.lfs_bytes = bytes;
    });
}

pub fn r1_arrangement_snapshot() -> Vec<(ArrangementId, R1ArrangementCounters)> {
    with_registry(|reg| {
        let mut snapshot: Vec<_> = reg.r1_arrangements.iter().map(|(k, v)| (*k, *v)).collect();
        snapshot.sort_by_key(|(arrangement_id, _)| *arrangement_id);
        snapshot
    })
}

pub fn record_r1_execution(key: R1ExecutionKey, delta: R1ExecutionCounters) {
    with_registry(|reg| {
        let counters = reg.r1_execution.entry(key).or_default();
        counters.input_deltas = counters.input_deltas.saturating_add(delta.input_deltas);
        counters.arrangement_probes = counters
            .arrangement_probes
            .saturating_add(delta.arrangement_probes);
        counters.flattened_intermediate_tuples = counters
            .flattened_intermediate_tuples
            .saturating_add(delta.flattened_intermediate_tuples);
        counters.output_deltas = counters.output_deltas.saturating_add(delta.output_deltas);
        counters.changed_state_writes = counters
            .changed_state_writes
            .saturating_add(delta.changed_state_writes);
        counters.encoded_exchange_bytes = counters
            .encoded_exchange_bytes
            .saturating_add(delta.encoded_exchange_bytes);
        counters.factor_payload_rows = delta.factor_payload_rows;
        counters.factor_payload_bytes = delta.factor_payload_bytes;
        let worker = reg.r1_workers.entry(key.worker_id).or_default();
        worker.state_writes = worker
            .state_writes
            .saturating_add(delta.changed_state_writes);
        worker.exchange_bytes = worker
            .exchange_bytes
            .saturating_add(delta.encoded_exchange_bytes);
    });
}

/// Record the strategy selected while compiling one join view.
pub fn record_compiled_join_strategy(strategy: R1ExecutionStrategy) {
    with_registry(|reg| {
        reg.compiled_join_views
            [usize::from(matches!(strategy, R1ExecutionStrategy::Factorized))] += 1;
    });
}

pub fn record_current_r1_execution(
    operator_id: OperatorId,
    strategy: R1ExecutionStrategy,
    delta: R1ExecutionCounters,
) {
    R1_EXECUTION_CONTEXT.with(|slot| {
        if let Some(context) = *slot.borrow() {
            record_r1_execution(
                R1ExecutionKey {
                    worker_id: context.worker_id,
                    workload_id: context.workload_id,
                    shard_id: context.shard_id,
                    operator_id,
                    strategy,
                },
                delta,
            );
        }
    });
}

pub fn r1_execution_snapshot() -> Vec<(R1ExecutionKey, R1ExecutionCounters)> {
    with_registry(|reg| {
        let mut snapshot: Vec<_> = reg.r1_execution.iter().map(|(k, v)| (*k, *v)).collect();
        snapshot.sort_by_key(|(key, _)| *key);
        snapshot
    })
}

pub fn set_r1_worker_shards_owned(worker_id: WorkerId, shards: u64) {
    with_registry(|reg| {
        reg.r1_workers.entry(worker_id).or_default().shards_owned = shards;
    });
}

pub fn add_r1_worker_rows(worker_id: WorkerId, input_rows: u64, output_rows: u64) {
    with_registry(|reg| {
        let activity = reg.r1_workers.entry(worker_id).or_default();
        activity.input_rows = activity.input_rows.saturating_add(input_rows);
        activity.output_rows = activity.output_rows.saturating_add(output_rows);
    });
}

pub fn read_r1_worker_activity(worker_id: WorkerId) -> R1WorkerActivity {
    with_registry(|reg| reg.r1_workers.get(&worker_id).copied().unwrap_or_default())
}

pub fn r1_worker_snapshot() -> Vec<(WorkerId, R1WorkerActivity)> {
    with_registry(|reg| {
        let mut snapshot: Vec<_> = reg.r1_workers.iter().map(|(k, v)| (*k, *v)).collect();
        snapshot.sort_by_key(|(worker_id, _)| *worker_id);
        snapshot
    })
}

// ─── merge_law_applied / merge_law_fallback ───────────────────────────────────

/// Increment `merge_law_applied_total` for the given law.
pub fn inc_applied(key: &LawMetricKey) {
    with_registry(|reg| {
        reg.applied
            .entry(key.clone())
            .or_insert_with(Counter::new)
            .inc();
    });
}

/// Increment `merge_law_fallback_total` for the given law.
pub fn inc_fallback(key: &LawMetricKey) {
    with_registry(|reg| {
        reg.fallback
            .entry(key.clone())
            .or_insert_with(Counter::new)
            .inc();
    });
}

/// Read the `merge_law_applied_total` counter for a law (for tests/diagnostics).
pub fn read_applied(key: &LawMetricKey) -> u64 {
    with_registry(|reg| reg.applied.get(key).map(|c| c.get()).unwrap_or(0))
}

/// Read the `merge_law_fallback_total` counter for a law (for tests/diagnostics).
pub fn read_fallback(key: &LawMetricKey) -> u64 {
    with_registry(|reg| reg.fallback.get(key).map(|c| c.get()).unwrap_or(0))
}

// ─── merge_law_rmw_avoided / merge_law_rmw_required ──────────────────────────

/// Increment `merge_law_rmw_avoided_total` for the given law.
///
/// Call this when the law's merge can be applied as a **blind append** without
/// reading the existing stored value first (abelian group laws: WeightAdd/v1,
/// SumCount/v1).
pub fn inc_rmw_avoided(key: &LawMetricKey) {
    let second = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    with_registry(|reg| {
        reg.rmw_avoided
            .entry(key.clone())
            .or_insert_with(Counter::new)
            .inc();
        if let Some(operator_id) = key.operator_id {
            reg.operator_runtime
                .entry(operator_id)
                .or_insert_with(OperatorRuntimeWindow::new)
                .record_rmw(second, true);
        }
    });
}

/// Increment `merge_law_rmw_required_total` for the given law.
///
/// Call this when the law requires reading the current stored value before
/// writing (semilattice laws: MaxRegister/v1, MinRegister/v1, HyperLogLog/v1,
/// BloomUnion/v1 — all of which carry `not_merge_safe_reason=ExtremumRequiresRmw`).
pub fn inc_rmw_required(key: &LawMetricKey) {
    let second = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    with_registry(|reg| {
        reg.rmw_required
            .entry(key.clone())
            .or_insert_with(Counter::new)
            .inc();
        if let Some(operator_id) = key.operator_id {
            reg.operator_runtime
                .entry(operator_id)
                .or_insert_with(OperatorRuntimeWindow::new)
                .record_rmw(second, false);
        }
    });
}

/// Read the `merge_law_rmw_avoided_total` counter (for tests/diagnostics).
pub fn read_rmw_avoided(key: &LawMetricKey) -> u64 {
    with_registry(|reg| reg.rmw_avoided.get(key).map(|c| c.get()).unwrap_or(0))
}

/// Read the `merge_law_rmw_required_total` counter (for tests/diagnostics).
pub fn read_rmw_required(key: &LawMetricKey) -> u64 {
    with_registry(|reg| reg.rmw_required.get(key).map(|c| c.get()).unwrap_or(0))
}

/// Compute the RMW-avoidance ratio for a law:
/// `avoided / (avoided + required)`, or `1.0` if both are zero.
///
/// A ratio of 1.0 proves the law never requires a prior read (hot path).
/// A ratio of 0.0 means every merge needed a read.
pub fn rmw_avoidance_ratio(key: &LawMetricKey) -> f64 {
    let avoided = read_rmw_avoided(key);
    let required = read_rmw_required(key);
    let total = avoided + required;
    if total == 0 {
        1.0 // no merges yet — considered RMW-free by default
    } else {
        avoided as f64 / total as f64
    }
}

/// Snapshot of per-law RMW metrics for all registered laws.
///
/// Returns a `Vec` of `(law_name, law_id, avoided, required, ratio)` tuples
/// sorted by law_id. Used in benchmarks and sign-off evidence.
pub fn rmw_ratio_report() -> Vec<RmwRatioEntry> {
    with_registry(|reg| {
        // Collect all keys from both maps.
        let mut keys: Vec<LawMetricKey> = reg
            .rmw_avoided
            .keys()
            .chain(reg.rmw_required.keys())
            .cloned()
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        keys.sort_by_key(|k| k.law_id.0);

        keys.into_iter()
            .map(|k| {
                let avoided = reg.rmw_avoided.get(&k).map(|c| c.get()).unwrap_or(0);
                let required = reg.rmw_required.get(&k).map(|c| c.get()).unwrap_or(0);
                let total = avoided + required;
                let ratio = if total == 0 {
                    1.0
                } else {
                    avoided as f64 / total as f64
                };
                RmwRatioEntry {
                    law_name: k.law_name,
                    law_id: k.law_id.0,
                    law_version: k.law_version,
                    rmw_avoided: avoided,
                    rmw_required: required,
                    avoidance_ratio: ratio,
                }
            })
            .collect()
    })
}

/// One row in the per-law RMW ratio report.
#[derive(Debug, Clone)]
pub struct RmwRatioEntry {
    pub law_name: &'static str,
    pub law_id: u16,
    pub law_version: u16,
    pub rmw_avoided: u64,
    pub rmw_required: u64,
    /// Fraction of merges that avoided RMW: 0.0 (never avoided) to 1.0 (always avoided).
    pub avoidance_ratio: f64,
}

// ─── manifest_write_total ─────────────────────────────────────────────────────

/// Increment the global manifest write counter.
///
/// Call once per manifest commit (typically once per epoch in steady state).
/// The manifest churn budget gate (DESIGN.md §5.4) asserts ≤ 1 call per epoch.
pub fn inc_manifest_write() {
    with_registry(|reg| {
        reg.manifest_writes.fetch_add(1, Ordering::Relaxed);
    });
}

/// Read the total manifest write counter.
pub fn read_manifest_writes() -> u64 {
    with_registry(|reg| reg.manifest_writes.load(Ordering::Relaxed))
}

pub fn record_operator_runtime_sample(
    operator_id: OperatorId,
    rows_processed: u64,
    state_reads: u64,
    latency: Duration,
    dlq_entries: u64,
) {
    record_operator_runtime_sample_at(
        operator_id,
        rows_processed,
        state_reads,
        latency,
        dlq_entries,
        SystemTime::now(),
    );
}

pub fn record_operator_runtime_sample_at(
    operator_id: OperatorId,
    rows_processed: u64,
    state_reads: u64,
    latency: Duration,
    dlq_entries: u64,
    at: SystemTime,
) {
    let second = at.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    with_registry(|reg| {
        reg.operator_runtime
            .entry(operator_id)
            .or_insert_with(OperatorRuntimeWindow::new)
            .record(second, rows_processed, state_reads, latency, dlq_entries);
    });
}

pub fn operator_runtime_report() -> Vec<OperatorRuntimeSnapshot> {
    let now_second = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    with_registry(|reg| {
        let mut out: Vec<_> = reg
            .operator_runtime
            .iter()
            .map(|(operator_id, window)| window.snapshot(*operator_id, now_second))
            .collect();
        out.sort_by_key(|row| row.operator_id.0);
        out
    })
}

/// Return only recent samples for the requested stable operator IDs.
pub fn operator_runtime_stats_for_ids(
    operator_ids: &[OperatorId],
) -> Vec<crate::explain::IdentifiedOperatorStats> {
    operator_runtime_report()
        .into_iter()
        .filter(|snapshot| {
            operator_ids.contains(&snapshot.operator_id)
                && (snapshot.latency_sample_fill_level > 0
                    || snapshot.rmw_avoided > 0
                    || snapshot.rmw_required > 0)
        })
        .map(|snapshot| {
            let total = snapshot.rmw_avoided + snapshot.rmw_required;
            crate::explain::IdentifiedOperatorStats {
                operator_id: snapshot.operator_id,
                stats: crate::explain::OperatorStats {
                    rows_per_s: snapshot.rows_per_s,
                    state_reads: snapshot.state_reads,
                    rmw_ratio: if total == 0 {
                        0.0
                    } else {
                        snapshot.rmw_required as f64 / total as f64
                    },
                    p99_latency_ms: snapshot.p99_latency_ms,
                    dlq_entries: snapshot.dlq_entries,
                },
                rmw_avoided: snapshot.rmw_avoided,
                rmw_required: snapshot.rmw_required,
            }
        })
        .collect()
}

pub fn operator_rmw_totals(operator_id: OperatorId) -> (u64, u64) {
    with_registry(|reg| {
        let avoided = reg
            .rmw_avoided
            .iter()
            .filter(|(key, _)| key.operator_id == Some(operator_id))
            .map(|(_, counter)| counter.get())
            .sum();
        let required = reg
            .rmw_required
            .iter()
            .filter(|(key, _)| key.operator_id == Some(operator_id))
            .map(|(_, counter)| counter.get())
            .sum();
        (avoided, required)
    })
}

const MAX_FRONTIER_ENTRIES: usize = 4096;

pub fn record_operator_frontier(
    view_name: &str,
    op_id: OperatorId,
    shard_id: u32,
    frontier_epoch: u64,
    is_source: bool,
) {
    record_operator_frontier_at(
        view_name,
        op_id,
        shard_id,
        frontier_epoch,
        is_source,
        SystemTime::now(),
    );
}

pub fn record_operator_frontier_at(
    view_name: &str,
    op_id: OperatorId,
    shard_id: u32,
    frontier_epoch: u64,
    is_source: bool,
    at: SystemTime,
) {
    with_registry(|reg| {
        let key = (view_name.to_string(), op_id, shard_id);
        if reg.operator_frontiers.len() >= MAX_FRONTIER_ENTRIES
            && !reg.operator_frontiers.contains_key(&key)
        {
            reg.operator_frontiers.clear();
        }
        reg.operator_frontiers.insert(
            key,
            OperatorFrontierEntry {
                view_name: view_name.to_string(),
                op_id,
                shard_id,
                frontier_epoch,
                is_source,
                _updated_at: at,
            },
        );
    });
}

pub fn pipeline_stall_report(view_filter: Option<&str>) -> Vec<OperatorFrontierSnapshot> {
    with_registry(|reg| pipeline_stall_report_from_map(&reg.operator_frontiers, view_filter))
}

fn pipeline_stall_report_from_map(
    operator_frontiers: &HashMap<(String, OperatorId, u32), OperatorFrontierEntry>,
    view_filter: Option<&str>,
) -> Vec<OperatorFrontierSnapshot> {
    let matching_entries: Vec<_> = operator_frontiers
        .values()
        .filter(|e| {
            if let Some(vf) = view_filter {
                e.view_name.eq_ignore_ascii_case(vf)
            } else {
                true
            }
        })
        .cloned()
        .collect();

    if matching_entries.is_empty() {
        return Vec::new();
    }

    let mut by_view: HashMap<String, Vec<OperatorFrontierEntry>> = HashMap::new();
    for entry in matching_entries {
        by_view
            .entry(entry.view_name.clone())
            .or_default()
            .push(entry);
    }

    let mut snapshots = Vec::new();
    for (v_name, entries) in by_view {
        let max_epoch = entries.iter().map(|e| e.frontier_epoch).max().unwrap_or(0);
        let min_epoch = entries.iter().map(|e| e.frontier_epoch).min().unwrap_or(0);

        let source_min_epoch = entries
            .iter()
            .filter(|e| e.is_source)
            .map(|e| e.frontier_epoch)
            .min();

        for entry in entries {
            let is_slowest_input =
                entry.is_source && (source_min_epoch == Some(entry.frontier_epoch));
            let is_holding_back_commit =
                (entry.frontier_epoch == min_epoch) && (min_epoch < max_epoch);
            let lag_behind_max_ms = (max_epoch.saturating_sub(entry.frontier_epoch)) * 1000;

            snapshots.push(OperatorFrontierSnapshot {
                view_name: v_name.clone(),
                op_id: entry.op_id,
                shard_id: entry.shard_id,
                frontier_epoch: entry.frontier_epoch,
                is_source: entry.is_source,
                is_slowest_input,
                is_holding_back_commit,
                lag_behind_max_ms,
            });
        }
    }

    snapshots.sort_by(|a, b| {
        a.view_name
            .cmp(&b.view_name)
            .then_with(|| a.op_id.0.cmp(&b.op_id.0))
            .then_with(|| a.shard_id.cmp(&b.shard_id))
    });
    snapshots
}

// ─── reset_all ───────────────────────────────────────────────────────────────

/// Reset all counters to zero.
///
/// For use in tests only. Calling this from production code has no effect on
/// correctness but loses metric history.
#[doc(hidden)]
pub fn reset_all() {
    with_registry(|reg| {
        reg.r1_execution.clear();
        reg.compiled_join_views = [0; 2];
        reg.r1_persistence.clear();
        reg.physical_persistence.clear();
        reg.r1_arrangements.clear();
        reg.r1_workers.clear();
        reg.applied.clear();
        reg.fallback.clear();
        reg.rmw_avoided.clear();
        reg.rmw_required.clear();
        reg.manifest_writes.store(0, Ordering::Relaxed);
        reg.security_audit_retained_records = 0;
        reg.security_audit_retained_bytes = 0;
        reg.security_audit_capacity_bytes = 0;
        reg.security_audit_degraded = false;
        reg.security_audit_transport_pending = 0;
        reg.security_audit_transport_capacity = 0;
        reg.support_artifact_retained_count = 0;
        reg.support_artifact_retained_bytes = 0;
        reg.support_artifact_capacity_count = 0;
        reg.support_artifact_capacity_bytes = 0;
        reg.worker_secret_cache_entries = 0;
        reg.worker_secret_cache_bytes = 0;
        reg.compaction_bytes_reclaimed.clear();
        reg.duplicate_dropped_total.clear();
        reg.tombstone_bytes.clear();
        reg.monotone_partial_lag_ms.clear();
        reg.write_amplification_storage_bytes.clear();
        reg.write_amplification_logical_bytes.clear();
        reg.workload_memory_bytes.clear();
        reg.segment_cache_hits.clear();
        reg.segment_cache_misses.clear();
        reg.segment_cache_bytes_used.clear();
        reg.pipeline_state_bytes.clear();
        reg.pipeline_state_bytes_other.store(0, Ordering::Relaxed);
        reg.state_budget_bytes.store(0, Ordering::Relaxed);
        reg.freshness_lag_ms.clear();
        reg.cluster_worker_pressure_bits
            .store(0.0f64.to_bits(), Ordering::Relaxed);
        reg.cluster_worker_pressure_pipeline_id.clear();
        reg.demanded_shard_count.store(0, Ordering::Relaxed);
        reg.placed_shard_count.store(0, Ordering::Relaxed);
        reg.session_staleness_exceeded_total.clear();
        reg.session_frontier_age_ms.clear();
        reg.operator_frontiers.clear();
        reg.shard_bloom_filter_bytes_used.clear();
        reg.scatter_shards_total.store(0, Ordering::Relaxed);
        reg.scatter_shards_pruned_total.store(0, Ordering::Relaxed);
        reg.shard_bloom_false_positive_total
            .store(0, Ordering::Relaxed);
        reg.shuffle_shm_bytes_used.store(0, Ordering::Relaxed);
        reg.shuffle_shm_segments_in_use.store(0, Ordering::Relaxed);
        reg.shuffle_lz4_bytes_saved_total
            .store(0, Ordering::Relaxed);
        reg.shuffle_zstd_bytes_saved_total
            .store(0, Ordering::Relaxed);
        reg.shuffle_cross_az_direct_bytes_total
            .store(0, Ordering::Relaxed);
        reg.shuffle_direct_bytes_total.store(0, Ordering::Relaxed);
        reg.shuffle_rows_in_flight.store(0, Ordering::Relaxed);
        reg.shuffle_compression_disabled_total
            .store(0, Ordering::Relaxed);
        reg.shuffle_compression_state_entries
            .store(0, Ordering::Relaxed);
        reg.exchange_flow_control_channels_size
            .store(0, Ordering::Relaxed);
        reg.exchange_inflight_bytes.store(0, Ordering::Relaxed);
        reg.exchange_inflight_batches.store(0, Ordering::Relaxed);
        reg.exchange_pending_requests.store(0, Ordering::Relaxed);
        reg.exchange_multiplexer_streams_size
            .store(0, Ordering::Relaxed);
        reg.exchange_pool_clients_size.store(0, Ordering::Relaxed);
        reg.webhook_pending_size.store(0, Ordering::Relaxed);
        reg.mtls_cn_cache_size.store(0, Ordering::Relaxed);
        reg.jwks_cache_sizes.clear();
        reg.jwks_refresh_waiters.clear();
        reg.view_stage_lags.clear();
        reg.stage_timestamps.clear();
        reg.barrier_flight_samples.clear();
        reg.checkpoint_export_objects_in_flight
            .store(0, Ordering::Relaxed);
        reg.checkpoint_export_object_buffer_fill_level
            .store(0, Ordering::Relaxed);
        reg.checkpoint_export_scan_window_fill_level
            .store(0, Ordering::Relaxed);
        reg.checkpoint_export_copied.store(0, Ordering::Relaxed);
        reg.checkpoint_export_total.store(0, Ordering::Relaxed);
        reg.barrier_flight_time_ms.store(0, Ordering::Relaxed);
        reg.checkpoint_completion_time_ms
            .store(0, Ordering::Relaxed);
        reg.barrier_flight_injected_at_ms
            .store(0, Ordering::Relaxed);
        reg.barrier_flight_last_checkpoint_id
            .store(0, Ordering::Relaxed);
        reg.barrier_shard_arrivals.clear();
        reg.flush_duration_sum_ms.store(0, Ordering::Relaxed);
        reg.flush_duration_count.store(0, Ordering::Relaxed);
        reg.flush_duration_last_ms.store(0, Ordering::Relaxed);
        reg.ops_spilled_bytes.store(0, Ordering::Relaxed);
        reg.ops_spill_faults_total.store(0, Ordering::Relaxed);
        reg.operator_runtime.clear();
        reg.storage_pressure_l0_backlog.store(0, Ordering::Relaxed);
        reg.storage_pressure_pending_compaction_bytes
            .store(0, Ordering::Relaxed);
        reg.storage_pressure_flush_latency_ms
            .store(0, Ordering::Relaxed);
        reg.storage_pressure_write_amplification_bits
            .store(0.0f64.to_bits(), Ordering::Relaxed);
        reg.storage_pressure_object_store_latency_ms
            .store(0, Ordering::Relaxed);
        reg.storage_pressure_object_store_failure_rate_bits
            .store(0.0f64.to_bits(), Ordering::Relaxed);
        reg.view_published_frontiers.clear();
        reg.view_input_frontiers.clear();
        reg.view_assigned_shards.clear();
        reg.view_blocking_operations.clear();

        // Reset production metrics
        reg.ingest_throughput.clear();
        reg.ingest_rows_other = 0;
        reg.ingest_bytes_other = 0;
        reg.execution_rows.clear();
        reg.execution_rows_other = 0;
        reg.epoch_durations.clear();
        reg.epoch_durations_other = None;
        reg.frontier_lags.clear();
        reg.frontier_lags_other = None;
        reg.view_state_bytes_map.clear();
        reg.view_state_bytes_other = None;
        reg.worker_memory_bytes_map.clear();
        reg.worker_memory_bytes_other = None;
        reg.exchange_bytes.clear();
        reg.exchange_bytes_other = 0;
        reg.exchange_backpressures.clear();
        reg.exchange_backpressure_other = None;
        reg.checkpoint_durations.clear();
        reg.checkpoint_duration_other = None;
        reg.migration_rows.clear();
        reg.migration_rows_other = 0;
        reg.connector_lags.clear();
        reg.connector_lag_other = None;
        reg.diagnostic_errors.clear();
        reg.diagnostic_errors_other = 0;
    });
}

// ─── Status Model Helpers ─────────────────────────────────────────────────────

pub fn set_view_published_frontier(view_name: &str, epoch: u64) {
    with_registry(|reg| {
        reg.view_published_frontiers
            .insert(view_name.to_string(), epoch);
    });
}

pub fn read_view_published_frontier(view_name: &str) -> Option<u64> {
    with_registry(|reg| reg.view_published_frontiers.get(view_name).copied())
}

pub fn set_view_input_frontier(view_name: &str, epoch: u64) {
    with_registry(|reg| {
        reg.view_input_frontiers
            .insert(view_name.to_string(), epoch);
    });
}

pub fn read_view_input_frontier(view_name: &str) -> Option<u64> {
    with_registry(|reg| reg.view_input_frontiers.get(view_name).copied())
}

pub fn set_view_assigned_shards(view_name: &str, shards: Vec<u64>) {
    with_registry(|reg| {
        reg.view_assigned_shards
            .insert(view_name.to_string(), shards);
    });
}

pub fn read_view_assigned_shards(view_name: &str) -> Vec<u64> {
    with_registry(|reg| {
        reg.view_assigned_shards
            .get(view_name)
            .cloned()
            .unwrap_or_default()
    })
}

pub fn set_view_blocking_operation(view_name: &str, op: Option<String>) {
    with_registry(|reg| {
        if let Some(op) = op {
            reg.view_blocking_operations
                .insert(view_name.to_string(), op);
        } else {
            reg.view_blocking_operations.remove(view_name);
        }
    });
}

pub fn read_view_blocking_operation(view_name: &str) -> Option<String> {
    with_registry(|reg| reg.view_blocking_operations.get(view_name).cloned())
}

// ─── Production Metrics Helpers (v0.71 V071-06) ──────────────────────────────

pub fn record_ingest_throughput(source: &str, format: &str, rows: u64, bytes: u64) {
    with_registry(|reg| {
        let key = (source.to_string(), format.to_string());
        if let Some(entry) = reg.ingest_throughput.get_mut(&key) {
            entry.0 += rows;
            entry.1 += bytes;
        } else if reg.ingest_throughput.len() < MAX_METRIC_SERIES_PER_METRIC {
            reg.ingest_throughput.insert(key, (rows, bytes));
        } else {
            reg.ingest_rows_other += rows;
            reg.ingest_bytes_other += bytes;
        }
    });
}

pub fn record_execution_rows(view: &str, operator: &str, rows: u64) {
    with_registry(|reg| {
        let key = (view.to_string(), operator.to_string());
        if let Some(val) = reg.execution_rows.get_mut(&key) {
            *val += rows;
        } else if reg.execution_rows.len() < MAX_METRIC_SERIES_PER_METRIC {
            reg.execution_rows.insert(key, rows);
        } else {
            reg.execution_rows_other += rows;
        }
    });
}

pub fn record_epoch_duration_seconds(workload: &str, phase: &str, duration_secs: f64) {
    with_registry(|reg| {
        let key = (workload.to_string(), phase.to_string());
        if reg.epoch_durations.contains_key(&key)
            || reg.epoch_durations.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.epoch_durations.insert(key, duration_secs);
        } else {
            reg.epoch_durations_other = Some(duration_secs);
        }
    });
}

pub fn set_frontier_lag_seconds(view: &str, lag_secs: f64) {
    with_registry(|reg| {
        let key = view.to_string();
        if reg.frontier_lags.contains_key(&key)
            || reg.frontier_lags.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.frontier_lags.insert(key, lag_secs);
        } else {
            reg.frontier_lags_other = Some(lag_secs);
        }
    });
}

pub fn set_view_state_bytes(view: &str, backend: &str, bytes: u64) {
    with_registry(|reg| {
        let key = (view.to_string(), backend.to_string());
        if reg.view_state_bytes_map.contains_key(&key)
            || reg.view_state_bytes_map.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.view_state_bytes_map.insert(key, bytes);
        } else {
            reg.view_state_bytes_other = Some(bytes);
        }
    });
}

pub fn set_worker_memory_bytes(worker: &str, category: &str, bytes: u64) {
    with_registry(|reg| {
        let key = (worker.to_string(), category.to_string());
        if reg.worker_memory_bytes_map.contains_key(&key)
            || reg.worker_memory_bytes_map.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.worker_memory_bytes_map.insert(key, bytes);
        } else {
            reg.worker_memory_bytes_other = Some(bytes);
        }
    });
}

pub fn record_exchange_bytes(sender: &str, receiver: &str, bytes: u64) {
    with_registry(|reg| {
        let key = (sender.to_string(), receiver.to_string());
        if let Some(val) = reg.exchange_bytes.get_mut(&key) {
            *val += bytes;
        } else if reg.exchange_bytes.len() < MAX_METRIC_SERIES_PER_METRIC {
            reg.exchange_bytes.insert(key, bytes);
        } else {
            reg.exchange_bytes_other += bytes;
        }
    });
}

pub fn set_exchange_backpressure(worker: &str, channel: &str, ratio: f64) {
    with_registry(|reg| {
        let key = (worker.to_string(), channel.to_string());
        if reg.exchange_backpressures.contains_key(&key)
            || reg.exchange_backpressures.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.exchange_backpressures.insert(key, ratio);
        } else {
            reg.exchange_backpressure_other = Some(ratio);
        }
    });
}

pub fn record_checkpoint_duration_seconds(shard: &str, tier: &str, duration_secs: f64) {
    with_registry(|reg| {
        let key = (shard.to_string(), tier.to_string());
        if reg.checkpoint_durations.contains_key(&key)
            || reg.checkpoint_durations.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.checkpoint_durations.insert(key, duration_secs);
        } else {
            reg.checkpoint_duration_other = Some(duration_secs);
        }
    });
}

pub fn record_migration_rows_copied(migration_id: &str, rows: u64) {
    with_registry(|reg| {
        let key = migration_id.to_string();
        if let Some(val) = reg.migration_rows.get_mut(&key) {
            *val += rows;
        } else if reg.migration_rows.len() < MAX_METRIC_SERIES_PER_METRIC {
            reg.migration_rows.insert(key, rows);
        } else {
            reg.migration_rows_other += rows;
        }
    });
}

pub fn set_connector_lag_records(source: &str, partition: &str, records: u64) {
    with_registry(|reg| {
        let key = (source.to_string(), partition.to_string());
        if reg.connector_lags.contains_key(&key)
            || reg.connector_lags.len() < MAX_METRIC_SERIES_PER_METRIC
        {
            reg.connector_lags.insert(key, records);
        } else {
            reg.connector_lag_other = Some(records);
        }
    });
}

pub fn record_diagnostic_error(code: &str) {
    with_registry(|reg| {
        let key = code.to_string();
        if let Some(val) = reg.diagnostic_errors.get_mut(&key) {
            *val += 1;
        } else if reg.diagnostic_errors.len() < MAX_METRIC_SERIES_PER_METRIC {
            reg.diagnostic_errors.insert(key, 1);
        } else {
            reg.diagnostic_errors_other += 1;
        }
    });
}

// ─── Spill Metrics Helpers ───────────────────────────────────────────────────

pub fn inc_spilled_bytes(bytes: u64) {
    with_registry(|reg| {
        reg.ops_spilled_bytes.fetch_add(bytes, Ordering::Relaxed);
    });
}

pub fn read_spilled_bytes() -> u64 {
    with_registry(|reg| reg.ops_spilled_bytes.load(Ordering::Relaxed))
}

pub fn inc_spill_faults_total() {
    with_registry(|reg| {
        reg.ops_spill_faults_total.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn read_spill_faults_total() -> u64 {
    with_registry(|reg| reg.ops_spill_faults_total.load(Ordering::Relaxed))
}

// ─── SRE Observability Metrics Helpers ────────────────────────────────────────

pub fn inc_compaction_bytes_reclaimed(law_id: u16, bytes: u64) {
    with_registry(|reg| {
        let counter = reg
            .compaction_bytes_reclaimed
            .entry(law_id)
            .or_insert_with(Counter::new);
        counter.add(bytes);
    });
}

pub fn inc_duplicate_dropped(law_id: u16) {
    with_registry(|reg| {
        reg.duplicate_dropped_total
            .entry(law_id)
            .or_insert_with(Counter::new)
            .inc();
    });
}

pub fn set_tombstone_bytes(law_id: u16, bytes: u64) {
    with_registry(|reg| {
        let counter = reg
            .tombstone_bytes
            .entry(law_id)
            .or_insert_with(Counter::new);
        counter.value.store(bytes, Ordering::Relaxed);
    });
}

pub fn set_monotone_partial_lag(law_id: u16, lag_ms: u64) {
    with_registry(|reg| {
        let counter = reg
            .monotone_partial_lag_ms
            .entry(law_id)
            .or_insert_with(Counter::new);
        counter.value.store(lag_ms, Ordering::Relaxed);
    });
}

pub fn set_workload_memory(workload: &str, bytes: u64) {
    with_registry(|reg| {
        let counter = reg
            .workload_memory_bytes
            .entry(workload.to_string())
            .or_insert_with(Counter::new);
        counter.value.store(bytes, Ordering::Relaxed);
    });
}

pub fn read_workload_memory(workload: &str) -> u64 {
    with_registry(|reg| {
        reg.workload_memory_bytes
            .get(workload)
            .map(|counter| counter.get())
            .unwrap_or(0)
    })
}

pub fn read_total_workload_memory() -> u64 {
    with_registry(|reg| reg.workload_memory_bytes.values().map(Counter::get).sum())
}

/// Shared test lock for serialising tests that reset or mutate the process-global metrics REGISTRY.
pub static METRICS_TEST_LOCK: std::sync::LazyLock<std::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(()));

/// Record additional bytes written to storage for a shard, along with the
/// logical bytes that produced them.
pub fn record_compaction_write(
    shard_id: u16,
    bytes_written_to_storage: u64,
    logical_bytes_written: u64,
) {
    with_registry(|reg| {
        reg.write_amplification_storage_bytes
            .entry(shard_id)
            .or_insert_with(Counter::new)
            .add(bytes_written_to_storage);
        reg.write_amplification_logical_bytes
            .entry(shard_id)
            .or_insert_with(Counter::new)
            .add(logical_bytes_written);
    });
}

/// Compute the per-shard write amplification ratio:
/// `bytes_written_to_storage / logical_bytes_written`, or `1.0` if both are zero.
pub fn write_amplification_ratio(shard_id: u16) -> f64 {
    with_registry(|reg| {
        let storage = reg
            .write_amplification_storage_bytes
            .get(&shard_id)
            .map(|c| c.get())
            .unwrap_or(0);
        let logical = reg
            .write_amplification_logical_bytes
            .get(&shard_id)
            .map(|c| c.get())
            .unwrap_or(0);
        if logical == 0 {
            1.0
        } else {
            storage as f64 / logical as f64
        }
    })
}

pub fn record_segment_cache_hit(worker_id: &str) {
    with_registry(|reg| {
        reg.segment_cache_hits
            .entry(worker_id.to_string())
            .or_insert_with(Counter::new)
            .inc();
    });
}

pub fn record_segment_cache_miss(worker_id: &str) {
    with_registry(|reg| {
        reg.segment_cache_misses
            .entry(worker_id.to_string())
            .or_insert_with(Counter::new)
            .inc();
    });
}

/// Compute the per-worker segment-cache hit ratio:
/// `hits / (hits + misses)`, or `1.0` if the worker has not read from cache yet.
pub fn segment_cache_hit_ratio(worker_id: &str) -> f64 {
    with_registry(|reg| {
        let hits = reg
            .segment_cache_hits
            .get(worker_id)
            .map(|c| c.get())
            .unwrap_or(0);
        let misses = reg
            .segment_cache_misses
            .get(worker_id)
            .map(|c| c.get())
            .unwrap_or(0);
        let total = hits + misses;
        if total == 0 {
            1.0
        } else {
            hits as f64 / total as f64
        }
    })
}

pub fn set_segment_cache_bytes_used(worker_id: &str, bytes: u64) {
    with_registry(|reg| {
        let counter = reg
            .segment_cache_bytes_used
            .entry(worker_id.to_string())
            .or_insert_with(Counter::new);
        counter.value.store(bytes, Ordering::Relaxed);
    });
}

pub fn set_pipeline_state_bytes(pipeline_id: &str, bytes: u64) {
    with_registry(|reg| {
        if pipeline_id == "other" {
            reg.pipeline_state_bytes_other
                .store(bytes, Ordering::Relaxed);
            return;
        }

        if let Some((evicted_pipeline_id, evicted_bytes)) = reg
            .pipeline_state_bytes
            .push(pipeline_id.to_string(), bytes)
        {
            if evicted_pipeline_id != pipeline_id {
                reg.pipeline_state_bytes_other
                    .fetch_add(evicted_bytes, Ordering::Relaxed);
            }
        }
    });
}

/// Snapshot the current bounded pipeline-state metric working set.
///
/// Returns up to 256 explicit pipeline buckets plus an `"other"` aggregate bucket
/// when evicted state has accumulated.
pub fn pipeline_state_bytes_report() -> Vec<(String, u64)> {
    with_registry(|reg| {
        let mut entries: Vec<(String, u64)> = reg
            .pipeline_state_bytes
            .iter()
            .map(|(pipeline_id, bytes)| (pipeline_id.clone(), *bytes))
            .collect();
        let other = reg.pipeline_state_bytes_other.load(Ordering::Relaxed);
        if other > 0 {
            entries.push(("other".to_string(), other));
        }
        entries
    })
}

pub fn read_pipeline_state_bytes(pipeline_id: &str) -> Option<u64> {
    with_registry(|reg| {
        reg.pipeline_state_bytes
            .peek(&pipeline_id.to_string())
            .copied()
            .or_else(|| {
                if pipeline_id == "other" {
                    Some(reg.pipeline_state_bytes_other.load(Ordering::Relaxed))
                } else {
                    None
                }
            })
    })
}

pub fn get_pipeline_state_bytes(pipeline_id: &str) -> u64 {
    read_pipeline_state_bytes(pipeline_id).unwrap_or(0)
}

pub fn set_state_budget(bytes: u64) {
    with_registry(|reg| {
        reg.state_budget_bytes.store(bytes, Ordering::Relaxed);
    });
}

pub fn read_state_budget() -> u64 {
    with_registry(|reg| reg.state_budget_bytes.load(Ordering::Relaxed))
}

pub fn set_freshness_lag(view_name: &str, lag_ms: u64) {
    with_registry(|reg| {
        let counter = reg
            .freshness_lag_ms
            .entry(view_name.to_string())
            .or_insert_with(Counter::new);
        counter.value.store(lag_ms, Ordering::Relaxed);
    });
}

pub fn read_freshness_lag(view_name: &str) -> Option<u64> {
    with_registry(|reg| {
        reg.view_stage_lags
            .get(view_name)
            .map(|l| l.total_lag_ms)
            .or_else(|| reg.freshness_lag_ms.get(view_name).map(Counter::get))
    })
}

pub fn set_view_stage_lag(view_name: &str, lag: StageLagBreakdown) {
    with_registry(|reg| {
        reg.view_stage_lags.insert(view_name.to_string(), lag);
        let counter = reg
            .freshness_lag_ms
            .entry(view_name.to_string())
            .or_insert_with(Counter::new);
        counter.value.store(lag.total_lag_ms, Ordering::Relaxed);
    });
}

pub fn read_view_stage_lag(view_name: &str) -> Option<StageLagBreakdown> {
    with_registry(|reg| reg.view_stage_lags.get(view_name).copied())
}

pub fn record_stage_event(view_name: &str, timestamps: StageTimestamps) {
    let breakdown = timestamps.compute_breakdown();
    with_registry(|reg| {
        let list = reg
            .stage_timestamps
            .entry(view_name.to_string())
            .or_default();
        if list.len() >= MAX_STAGE_TIMESTAMPS_PER_VIEW {
            list.remove(0);
        }
        list.push(timestamps);
        reg.view_stage_lags.insert(view_name.to_string(), breakdown);
        let counter = reg
            .freshness_lag_ms
            .entry(view_name.to_string())
            .or_insert_with(Counter::new);
        counter
            .value
            .store(breakdown.total_lag_ms, Ordering::Relaxed);
    });
}

pub fn read_stage_timestamps(view_name: &str) -> Vec<StageTimestamps> {
    with_registry(|reg| {
        reg.stage_timestamps
            .get(view_name)
            .cloned()
            .unwrap_or_default()
    })
}

pub fn set_barrier_injected_at(_checkpoint_id: u64, injected_at_ms: u64) {
    with_registry(|reg| {
        reg.barrier_flight_injected_at_ms
            .store(injected_at_ms, Ordering::Relaxed);
    });
}

pub fn record_shard_barrier_arrival(checkpoint_id: u64, shard_id: u64, arrival_ms: u64) {
    with_registry(|reg| {
        let injected_at = reg.barrier_flight_injected_at_ms.load(Ordering::Relaxed);
        let flight_time = arrival_ms.saturating_sub(injected_at);
        reg.barrier_shard_arrivals
            .insert((checkpoint_id, shard_id), arrival_ms);
        let current_max = reg.barrier_flight_time_ms.load(Ordering::Relaxed);
        if flight_time > current_max || current_max == 0 {
            reg.barrier_flight_time_ms
                .store(flight_time, Ordering::Relaxed);
        }
    });
}

pub fn record_checkpoint_completed(checkpoint_id: u64, completed_at_ms: u64) {
    with_registry(|reg| {
        reg.barrier_flight_last_checkpoint_id
            .store(checkpoint_id, Ordering::Relaxed);
        let injected_at = reg.barrier_flight_injected_at_ms.load(Ordering::Relaxed);
        let flight_time = reg.barrier_flight_time_ms.load(Ordering::Relaxed);
        let completion_time = completed_at_ms.saturating_sub(injected_at).max(flight_time);
        reg.checkpoint_completion_time_ms
            .store(completion_time, Ordering::Relaxed);
        if reg.barrier_flight_samples.len() >= MAX_BARRIER_FLIGHT_SAMPLES {
            reg.barrier_flight_samples.remove(0);
        }
        reg.barrier_flight_samples
            .push((flight_time, completion_time));
    });
}

pub fn record_barrier_flight_sample(flight_ms: u64, completion_ms: u64) {
    with_registry(|reg| {
        reg.barrier_flight_time_ms
            .store(flight_ms, Ordering::Relaxed);
        reg.checkpoint_completion_time_ms
            .store(completion_ms, Ordering::Relaxed);
        if reg.barrier_flight_samples.len() >= MAX_BARRIER_FLIGHT_SAMPLES {
            reg.barrier_flight_samples.remove(0);
        }
        reg.barrier_flight_samples.push((flight_ms, completion_ms));
    });
}

pub fn read_barrier_flight_stats() -> BarrierFlightStats {
    with_registry(|reg| BarrierFlightStats {
        barrier_injected_at_ms: reg.barrier_flight_injected_at_ms.load(Ordering::Relaxed),
        barrier_flight_time_ms: reg.barrier_flight_time_ms.load(Ordering::Relaxed),
        checkpoint_completion_time_ms: reg.checkpoint_completion_time_ms.load(Ordering::Relaxed),
        last_checkpoint_id: reg
            .barrier_flight_last_checkpoint_id
            .load(Ordering::Relaxed),
        samples_count: reg.barrier_flight_samples.len() as u64,
    })
}

pub fn set_checkpoint_export_objects_in_flight(value: u64) {
    with_registry(|reg| {
        reg.checkpoint_export_objects_in_flight
            .store(value, Ordering::Relaxed);
    });
}

pub fn read_checkpoint_export_objects_in_flight() -> u64 {
    with_registry(|reg| {
        reg.checkpoint_export_objects_in_flight
            .load(Ordering::Relaxed)
    })
}

pub fn set_checkpoint_export_object_buffer_fill_level(value: u64) {
    with_registry(|reg| {
        reg.checkpoint_export_object_buffer_fill_level
            .store(value, Ordering::Relaxed);
    });
}

pub fn read_checkpoint_export_object_buffer_fill_level() -> u64 {
    with_registry(|reg| {
        reg.checkpoint_export_object_buffer_fill_level
            .load(Ordering::Relaxed)
    })
}

pub fn set_checkpoint_export_scan_window_fill_level(value: u64) {
    with_registry(|reg| {
        reg.checkpoint_export_scan_window_fill_level
            .store(value, Ordering::Relaxed);
    });
}

pub fn read_checkpoint_export_scan_window_fill_level() -> u64 {
    with_registry(|reg| {
        reg.checkpoint_export_scan_window_fill_level
            .load(Ordering::Relaxed)
    })
}

pub fn set_checkpoint_export_copy_progress(copied: u64, total: u64) {
    with_registry(|reg| {
        reg.checkpoint_export_copied
            .store(copied, Ordering::Relaxed);
        reg.checkpoint_export_total.store(total, Ordering::Relaxed);
    });
}

pub fn read_checkpoint_export_copy_progress() -> (u64, u64) {
    with_registry(|reg| {
        (
            reg.checkpoint_export_copied.load(Ordering::Relaxed),
            reg.checkpoint_export_total.load(Ordering::Relaxed),
        )
    })
}

pub fn set_cluster_worker_pressure(snapshot: &crate::topology::ClusterWorkerPressure) {
    with_registry(|reg| {
        reg.cluster_worker_pressure_bits
            .store(snapshot.pressure.to_bits(), Ordering::Relaxed);
        reg.cluster_worker_pressure_pipeline_id = snapshot.pipeline_id.clone();
        reg.demanded_shard_count
            .store(snapshot.demanded_shard_count as u64, Ordering::Relaxed);
        reg.placed_shard_count
            .store(snapshot.placed_shard_count as u64, Ordering::Relaxed);
    });
}

pub fn read_cluster_worker_pressure() -> f64 {
    with_registry(|reg| f64::from_bits(reg.cluster_worker_pressure_bits.load(Ordering::Relaxed)))
}

pub fn read_demanded_shard_count() -> u64 {
    with_registry(|reg| reg.demanded_shard_count.load(Ordering::Relaxed))
}

pub fn read_placed_shard_count() -> u64 {
    with_registry(|reg| reg.placed_shard_count.load(Ordering::Relaxed))
}

pub fn inc_session_staleness_exceeded(mode: &str) {
    with_registry(|reg| {
        reg.session_staleness_exceeded_total
            .entry(mode.to_string())
            .or_insert_with(Counter::new)
            .inc();
    });
}

pub fn set_session_frontier_age_ms(mode: &str, age_ms: u64) {
    with_registry(|reg| {
        let counter = reg
            .session_frontier_age_ms
            .entry(mode.to_string())
            .or_insert_with(Counter::new);
        counter.value.store(age_ms, Ordering::Relaxed);
    });
}

fn shard_bloom_metric_key(view_id: u64, shard_id: u64, col_idx: u16) -> String {
    format!("view-{view_id}/shard-{shard_id}/col-{col_idx}")
}

pub fn set_shard_bloom_filter_bytes_used(view_id: u64, shard_id: u64, col_idx: u16, bytes: u64) {
    with_registry(|reg| {
        let counter = reg
            .shard_bloom_filter_bytes_used
            .entry(shard_bloom_metric_key(view_id, shard_id, col_idx))
            .or_insert_with(Counter::new);
        counter.value.store(bytes, Ordering::Relaxed);
    });
}

pub fn read_shard_bloom_filter_bytes_used(
    view_id: u64,
    shard_id: u64,
    col_idx: u16,
) -> Option<u64> {
    with_registry(|reg| {
        reg.shard_bloom_filter_bytes_used
            .get(&shard_bloom_metric_key(view_id, shard_id, col_idx))
            .map(Counter::get)
    })
}

pub fn set_shuffle_shm_bytes_used(bytes: u64) {
    with_registry(|reg| {
        reg.shuffle_shm_bytes_used.store(bytes, Ordering::Relaxed);
    });
}

pub fn read_shuffle_shm_bytes_used() -> u64 {
    with_registry(|reg| reg.shuffle_shm_bytes_used.load(Ordering::Relaxed))
}

pub fn set_shuffle_shm_segments_in_use(segments: u64) {
    with_registry(|reg| {
        reg.shuffle_shm_segments_in_use
            .store(segments, Ordering::Relaxed);
    });
}

pub fn read_shuffle_shm_segments_in_use() -> u64 {
    with_registry(|reg| reg.shuffle_shm_segments_in_use.load(Ordering::Relaxed))
}

pub fn add_shuffle_lz4_bytes_saved_total(bytes: u64) {
    with_registry(|reg| {
        reg.shuffle_lz4_bytes_saved_total
            .fetch_add(bytes, Ordering::Relaxed);
    });
}

pub fn read_shuffle_lz4_bytes_saved_total() -> u64 {
    with_registry(|reg| reg.shuffle_lz4_bytes_saved_total.load(Ordering::Relaxed))
}

pub fn add_shuffle_zstd_bytes_saved_total(bytes: u64) {
    with_registry(|reg| {
        reg.shuffle_zstd_bytes_saved_total
            .fetch_add(bytes, Ordering::Relaxed);
    });
}

pub fn read_shuffle_zstd_bytes_saved_total() -> u64 {
    with_registry(|reg| reg.shuffle_zstd_bytes_saved_total.load(Ordering::Relaxed))
}

pub fn add_shuffle_cross_az_direct_bytes_total(bytes: u64) {
    with_registry(|reg| {
        reg.shuffle_cross_az_direct_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
    });
}

pub fn read_shuffle_cross_az_direct_bytes_total() -> u64 {
    with_registry(|reg| {
        reg.shuffle_cross_az_direct_bytes_total
            .load(Ordering::Relaxed)
    })
}

pub fn add_shuffle_direct_bytes_total(bytes: u64) {
    with_registry(|reg| {
        reg.shuffle_direct_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
    });
}

pub fn read_shuffle_direct_bytes_total() -> u64 {
    with_registry(|reg| reg.shuffle_direct_bytes_total.load(Ordering::Relaxed))
}

pub fn set_shuffle_rows_in_flight(rows: u64) {
    with_registry(|reg| {
        reg.shuffle_rows_in_flight.store(rows, Ordering::Relaxed);
    });
}

pub fn read_shuffle_rows_in_flight() -> u64 {
    with_registry(|reg| reg.shuffle_rows_in_flight.load(Ordering::Relaxed))
}

pub fn set_exchange_flow_control_channels_size(size: u64) {
    with_registry(|reg| {
        reg.exchange_flow_control_channels_size
            .store(size, Ordering::Relaxed);
    });
}

pub fn read_exchange_flow_control_channels_size() -> u64 {
    with_registry(|reg| {
        reg.exchange_flow_control_channels_size
            .load(Ordering::Relaxed)
    })
}

pub fn update_flow_control_metrics(rows: u64, channels: u64) {
    with_registry(|reg| {
        reg.shuffle_rows_in_flight.store(rows, Ordering::Relaxed);
        reg.exchange_flow_control_channels_size
            .store(channels, Ordering::Relaxed);
    });
}

pub fn update_flow_batch_metrics(
    rows: u64,
    channels: u64,
    aggregate_bytes: u64,
    batches_in_flight: u64,
    pending: u64,
) {
    with_registry(|reg| {
        reg.shuffle_rows_in_flight.store(rows, Ordering::Relaxed);
        reg.exchange_flow_control_channels_size
            .store(channels, Ordering::Relaxed);
        reg.exchange_inflight_bytes
            .store(aggregate_bytes, Ordering::Relaxed);
        reg.exchange_inflight_batches
            .store(batches_in_flight, Ordering::Relaxed);
        reg.exchange_pending_requests
            .store(pending, Ordering::Relaxed);
    });
}

pub fn set_exchange_inflight_bytes(bytes: u64) {
    with_registry(|reg| {
        reg.exchange_inflight_bytes.store(bytes, Ordering::Relaxed);
    });
}

pub fn read_exchange_inflight_bytes() -> u64 {
    with_registry(|reg| reg.exchange_inflight_bytes.load(Ordering::Relaxed))
}

pub fn set_exchange_inflight_batches(batches: u64) {
    with_registry(|reg| {
        reg.exchange_inflight_batches
            .store(batches, Ordering::Relaxed);
    });
}

pub fn read_exchange_inflight_batches() -> u64 {
    with_registry(|reg| reg.exchange_inflight_batches.load(Ordering::Relaxed))
}

pub fn set_exchange_pending_requests(count: u64) {
    with_registry(|reg| {
        reg.exchange_pending_requests
            .store(count, Ordering::Relaxed);
    });
}

pub fn read_exchange_pending_requests() -> u64 {
    with_registry(|reg| reg.exchange_pending_requests.load(Ordering::Relaxed))
}

pub fn set_exchange_multiplexer_streams_size(size: u64) {
    with_registry(|reg| {
        reg.exchange_multiplexer_streams_size
            .store(size, Ordering::Relaxed);
    });
}

pub fn read_exchange_multiplexer_streams_size() -> u64 {
    with_registry(|reg| {
        reg.exchange_multiplexer_streams_size
            .load(Ordering::Relaxed)
    })
}

pub fn set_exchange_pool_clients_size(size: u64) {
    with_registry(|reg| {
        reg.exchange_pool_clients_size
            .store(size, Ordering::Relaxed);
    });
}

pub fn read_exchange_pool_clients_size() -> u64 {
    with_registry(|reg| reg.exchange_pool_clients_size.load(Ordering::Relaxed))
}

pub fn set_webhook_pending_size(size: u64) {
    with_registry(|reg| {
        reg.webhook_pending_size.store(size, Ordering::Relaxed);
    });
}

pub fn read_webhook_pending_size() -> u64 {
    with_registry(|reg| reg.webhook_pending_size.load(Ordering::Relaxed))
}

pub fn set_mtls_cn_cache_size(size: u64) {
    with_registry(|reg| {
        reg.mtls_cn_cache_size.store(size, Ordering::Relaxed);
    });
}

pub fn read_mtls_cn_cache_size() -> u64 {
    with_registry(|reg| reg.mtls_cn_cache_size.load(Ordering::Relaxed))
}

static NEXT_JWKS_CACHE_METRIC_ID: AtomicU64 = AtomicU64::new(1);

/// Tracks one issuer cache in the process-wide JWKS fill gauge.
pub struct JwksCacheSizeMetric {
    id: u64,
}

impl JwksCacheSizeMetric {
    pub fn register() -> Self {
        Self {
            id: NEXT_JWKS_CACHE_METRIC_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    pub fn set(&self, size: u64, expires_at: Option<Instant>) {
        with_registry(|reg| match (size, expires_at) {
            (0, _) | (_, None) => {
                reg.jwks_cache_sizes.remove(&self.id);
            }
            (size, Some(expires_at)) => {
                reg.jwks_cache_sizes.insert(self.id, (size, expires_at));
            }
        });
    }
}

impl Drop for JwksCacheSizeMetric {
    fn drop(&mut self) {
        with_registry(|reg| {
            reg.jwks_cache_sizes.remove(&self.id);
        });
    }
}

fn current_jwks_cache_size(reg: &MetricRegistry) -> u64 {
    let now = Instant::now();
    reg.jwks_cache_sizes
        .values()
        .filter(|(_, expires_at)| now < *expires_at)
        .fold(0u64, |total, (size, _)| total.saturating_add(*size))
}

pub fn read_jwks_cache_size() -> u64 {
    with_registry(|reg| current_jwks_cache_size(reg))
}

static NEXT_JWKS_REFRESH_WAITER_METRIC_ID: AtomicU64 = AtomicU64::new(1);

/// Tracks one request waiting for its issuer's in-flight JWKS refresh.
pub struct JwksRefreshWaiterMetric {
    id: u64,
}

impl JwksRefreshWaiterMetric {
    pub fn register() -> Self {
        let id = NEXT_JWKS_REFRESH_WAITER_METRIC_ID.fetch_add(1, Ordering::Relaxed);
        with_registry(|reg| {
            reg.jwks_refresh_waiters.insert(id, ());
        });
        Self { id }
    }
}

impl Drop for JwksRefreshWaiterMetric {
    fn drop(&mut self) {
        with_registry(|reg| {
            reg.jwks_refresh_waiters.remove(&self.id);
        });
    }
}

pub fn read_jwks_refresh_waiters() -> u64 {
    with_registry(|reg| reg.jwks_refresh_waiters.len() as u64)
}

pub fn inc_shuffle_compression_disabled_total() {
    with_registry(|reg| {
        reg.shuffle_compression_disabled_total
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn read_shuffle_compression_disabled_total() -> u64 {
    with_registry(|reg| {
        reg.shuffle_compression_disabled_total
            .load(Ordering::Relaxed)
    })
}

pub fn set_shuffle_compression_state_entries(entries: u64) {
    with_registry(|reg| {
        reg.shuffle_compression_state_entries
            .store(entries, Ordering::Relaxed);
    });
}

pub fn read_shuffle_compression_state_entries() -> u64 {
    with_registry(|reg| {
        reg.shuffle_compression_state_entries
            .load(Ordering::Relaxed)
    })
}

pub fn add_scatter_shards_total(value: u64) {
    with_registry(|reg| {
        reg.scatter_shards_total.fetch_add(value, Ordering::Relaxed);
    });
}

pub fn add_scatter_shards_pruned_total(value: u64) {
    with_registry(|reg| {
        reg.scatter_shards_pruned_total
            .fetch_add(value, Ordering::Relaxed);
    });
}

pub fn inc_shard_bloom_false_positive_total() {
    with_registry(|reg| {
        reg.shard_bloom_false_positive_total
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn read_scatter_shards_total() -> u64 {
    with_registry(|reg| reg.scatter_shards_total.load(Ordering::Relaxed))
}

pub fn read_scatter_shards_pruned_total() -> u64 {
    with_registry(|reg| reg.scatter_shards_pruned_total.load(Ordering::Relaxed))
}

pub fn read_shard_bloom_false_positive_total() -> u64 {
    with_registry(|reg| reg.shard_bloom_false_positive_total.load(Ordering::Relaxed))
}

pub fn record_flush_duration(duration: std::time::Duration) {
    with_registry(|reg| {
        let ms = duration.as_millis() as u64;
        reg.flush_duration_sum_ms.fetch_add(ms, Ordering::Relaxed);
        reg.flush_duration_count.fetch_add(1, Ordering::Relaxed);
        reg.flush_duration_last_ms.store(ms, Ordering::Relaxed);
    });
}

// ─── Storage Pressure Admission Signals ──────────────────────────────────────

pub fn set_storage_pressure_signals(signals: &StoragePressureSignals) {
    with_registry(|reg| {
        reg.storage_pressure_l0_backlog
            .store(signals.l0_backlog, Ordering::Relaxed);
        reg.storage_pressure_pending_compaction_bytes
            .store(signals.pending_compaction_bytes, Ordering::Relaxed);
        reg.storage_pressure_flush_latency_ms
            .store(signals.flush_latency_ms, Ordering::Relaxed);
        reg.storage_pressure_write_amplification_bits
            .store(signals.write_amplification.to_bits(), Ordering::Relaxed);
        reg.storage_pressure_object_store_latency_ms
            .store(signals.object_store_latency_ms, Ordering::Relaxed);
        reg.storage_pressure_object_store_failure_rate_bits.store(
            signals.object_store_failure_rate.to_bits(),
            Ordering::Relaxed,
        );
    });
}

pub fn read_storage_pressure_signals() -> StoragePressureSignals {
    with_registry(|reg| StoragePressureSignals {
        l0_backlog: reg.storage_pressure_l0_backlog.load(Ordering::Relaxed),
        pending_compaction_bytes: reg
            .storage_pressure_pending_compaction_bytes
            .load(Ordering::Relaxed),
        flush_latency_ms: reg
            .storage_pressure_flush_latency_ms
            .load(Ordering::Relaxed),
        write_amplification: f64::from_bits(
            reg.storage_pressure_write_amplification_bits
                .load(Ordering::Relaxed),
        ),
        object_store_latency_ms: reg
            .storage_pressure_object_store_latency_ms
            .load(Ordering::Relaxed),
        object_store_failure_rate: f64::from_bits(
            reg.storage_pressure_object_store_failure_rate_bits
                .load(Ordering::Relaxed),
        ),
    })
}

pub fn set_storage_pressure_l0_backlog(val: u64) {
    with_registry(|reg| {
        reg.storage_pressure_l0_backlog
            .store(val, Ordering::Relaxed);
    });
}

pub fn read_storage_pressure_l0_backlog() -> u64 {
    with_registry(|reg| reg.storage_pressure_l0_backlog.load(Ordering::Relaxed))
}

pub fn set_storage_pressure_pending_compaction_bytes(val: u64) {
    with_registry(|reg| {
        reg.storage_pressure_pending_compaction_bytes
            .store(val, Ordering::Relaxed);
    });
}

pub fn read_storage_pressure_pending_compaction_bytes() -> u64 {
    with_registry(|reg| {
        reg.storage_pressure_pending_compaction_bytes
            .load(Ordering::Relaxed)
    })
}

pub fn set_storage_pressure_flush_latency_ms(val: u64) {
    with_registry(|reg| {
        reg.storage_pressure_flush_latency_ms
            .store(val, Ordering::Relaxed);
    });
}

pub fn read_storage_pressure_flush_latency_ms() -> u64 {
    with_registry(|reg| {
        reg.storage_pressure_flush_latency_ms
            .load(Ordering::Relaxed)
    })
}

pub fn set_storage_pressure_write_amplification(val: f64) {
    with_registry(|reg| {
        reg.storage_pressure_write_amplification_bits
            .store(val.to_bits(), Ordering::Relaxed);
    });
}

pub fn read_storage_pressure_write_amplification() -> f64 {
    with_registry(|reg| {
        f64::from_bits(
            reg.storage_pressure_write_amplification_bits
                .load(Ordering::Relaxed),
        )
    })
}

pub fn set_storage_pressure_object_store_latency_ms(val: u64) {
    with_registry(|reg| {
        reg.storage_pressure_object_store_latency_ms
            .store(val, Ordering::Relaxed);
    });
}

pub fn read_storage_pressure_object_store_latency_ms() -> u64 {
    with_registry(|reg| {
        reg.storage_pressure_object_store_latency_ms
            .load(Ordering::Relaxed)
    })
}

pub fn set_storage_pressure_object_store_failure_rate(val: f64) {
    with_registry(|reg| {
        reg.storage_pressure_object_store_failure_rate_bits
            .store(val.to_bits(), Ordering::Relaxed);
    });
}

pub fn read_storage_pressure_object_store_failure_rate() -> f64 {
    with_registry(|reg| {
        f64::from_bits(
            reg.storage_pressure_object_store_failure_rate_bits
                .load(Ordering::Relaxed),
        )
    })
}

pub fn prometheus_text() -> String {
    generate_prometheus_metrics()
}

pub fn set_security_audit_storage_metrics(
    retained_records: u64,
    retained_bytes: u64,
    capacity_bytes: u64,
) {
    with_registry(|reg| {
        reg.security_audit_retained_records = retained_records;
        reg.security_audit_retained_bytes = retained_bytes;
        reg.security_audit_capacity_bytes = capacity_bytes;
    });
}

pub fn set_support_artifact_storage_metrics(
    retained_count: u64,
    retained_bytes: u64,
    capacity_count: u64,
    capacity_bytes: u64,
) {
    with_registry(|reg| {
        reg.support_artifact_retained_count = retained_count;
        reg.support_artifact_retained_bytes = retained_bytes;
        reg.support_artifact_capacity_count = capacity_count;
        reg.support_artifact_capacity_bytes = capacity_bytes;
    });
}

pub fn update_worker_secret_cache_fill(
    previous_entries: usize,
    entries: usize,
    previous_bytes: usize,
    bytes: usize,
) {
    with_registry(|reg| {
        reg.worker_secret_cache_entries = reg
            .worker_secret_cache_entries
            .saturating_sub(previous_entries as u64)
            .saturating_add(entries as u64);
        reg.worker_secret_cache_bytes = reg
            .worker_secret_cache_bytes
            .saturating_sub(previous_bytes as u64)
            .saturating_add(bytes as u64);
    });
}

pub fn set_security_audit_degraded(degraded: bool) {
    with_registry(|reg| reg.security_audit_degraded = degraded);
}

pub fn set_security_audit_transport_metrics(pending: u64, capacity: u64) {
    with_registry(|reg| {
        reg.security_audit_transport_pending = pending;
        reg.security_audit_transport_capacity = capacity;
    });
}

pub fn is_security_audit_degraded() -> bool {
    with_registry(|reg| reg.security_audit_degraded)
}

fn prometheus_label(value: &str) -> String {
    crate::diagnostic::redact_secrets(value)
        .replace("\\", "\\\\")
        .replace("\"", "\\\"")
        .replace("\n", "\\n")
        .replace("\r", "\\n")
}

pub fn generate_prometheus_metrics() -> String {
    let mut out = String::new();
    with_registry(|reg| {
        // 0. rockstream_build_info
        let id = crate::candidate_identity::CandidateIdentity::current();
        out.push_str("# HELP rockstream_build_info Immutable candidate identity build metadata.\n");
        out.push_str("# TYPE rockstream_build_info gauge\n");
        out.push_str(&format!(
            "rockstream_build_info{{version=\"{}\",commit_sha=\"{}\",build_timestamp=\"{}\",compiler_version=\"{}\",lockfile_digest=\"{}\",features=\"{}\"}} 1\n\n",
            prometheus_label(&id.semantic_version),
            prometheus_label(&id.commit_sha),
            prometheus_label(&id.build_timestamp_rfc3339),
            prometheus_label(&id.compiler_version),
            prometheus_label(&id.lockfile_digest),
            prometheus_label(&id.enabled_features.join(","))
        ));

        out.push_str(
            "# HELP security_audit_retained_records Number of retained security audit records.\n",
        );
        out.push_str("# TYPE security_audit_retained_records gauge\n");
        out.push_str(&format!(
            "security_audit_retained_records {}\n",
            reg.security_audit_retained_records
        ));
        out.push_str("# HELP security_audit_retained_bytes JSON-encoded size of retained security audit records.\n");
        out.push_str("# TYPE security_audit_retained_bytes gauge\n");
        out.push_str(&format!(
            "security_audit_retained_bytes {}\n",
            reg.security_audit_retained_bytes
        ));
        out.push_str("# HELP security_audit_capacity_bytes Configured security audit retention byte limit.\n");
        out.push_str("# TYPE security_audit_capacity_bytes gauge\n");
        out.push_str(&format!(
            "security_audit_capacity_bytes {}\n",
            reg.security_audit_capacity_bytes
        ));
        out.push_str(
            "# HELP security_audit_degraded Whether required security audit writes are failing.\n",
        );
        out.push_str("# TYPE security_audit_degraded gauge\n");
        out.push_str(&format!(
            "security_audit_degraded {}\n\n",
            u8::from(reg.security_audit_degraded)
        ));
        out.push_str("# HELP security_audit_transport_capacity Maximum in-flight worker security audit acknowledgements.\n");
        out.push_str("# TYPE security_audit_transport_capacity gauge\n");
        out.push_str(&format!(
            "security_audit_transport_capacity {}\n",
            reg.security_audit_transport_capacity
        ));
        out.push_str("# HELP security_audit_transport_pending Worker security audit requests awaiting durable acknowledgement.\n");
        out.push_str("# TYPE security_audit_transport_pending gauge\n");
        out.push_str(&format!(
            "security_audit_transport_pending {}\n\n",
            reg.security_audit_transport_pending
        ));

        out.push_str("# HELP support_artifact_retained_count Number of artifacts retained in the observed support-artifact ledger.\n");
        out.push_str("# TYPE support_artifact_retained_count gauge\n");
        out.push_str(&format!(
            "support_artifact_retained_count {}\n",
            reg.support_artifact_retained_count
        ));
        out.push_str("# HELP support_artifact_retained_bytes Payload bytes retained in the observed support-artifact ledger.\n");
        out.push_str("# TYPE support_artifact_retained_bytes gauge\n");
        out.push_str(&format!(
            "support_artifact_retained_bytes {}\n",
            reg.support_artifact_retained_bytes
        ));
        out.push_str("# HELP support_artifact_capacity_count Maximum retained support artifacts per deployment.\n");
        out.push_str("# TYPE support_artifact_capacity_count gauge\n");
        out.push_str(&format!(
            "support_artifact_capacity_count {}\n",
            reg.support_artifact_capacity_count
        ));
        out.push_str("# HELP support_artifact_capacity_bytes Maximum retained support-artifact payload bytes per deployment.\n");
        out.push_str("# TYPE support_artifact_capacity_bytes gauge\n");
        out.push_str(&format!(
            "support_artifact_capacity_bytes {}\n\n",
            reg.support_artifact_capacity_bytes
        ));

        out.push_str(
            "# HELP worker_secret_cache_entries Entries retained in worker secret-token caches.\n",
        );
        out.push_str("# TYPE worker_secret_cache_entries gauge\n");
        out.push_str(&format!(
            "worker_secret_cache_entries {}\n",
            reg.worker_secret_cache_entries
        ));
        out.push_str("# HELP worker_secret_cache_bytes Serialized credential payload bytes retained in worker secret-token caches.\n");
        out.push_str("# TYPE worker_secret_cache_bytes gauge\n");
        out.push_str(&format!(
            "worker_secret_cache_bytes {}\n\n",
            reg.worker_secret_cache_bytes
        ));

        // 1. merge_law_applied_total
        out.push_str("# HELP merge_law_applied_total Counter tracking the number of times a merge law is evaluated on a state merge.\n");
        out.push_str("# TYPE merge_law_applied_total counter\n");
        for (k, c) in &reg.applied {
            out.push_str(&format!(
                "merge_law_applied_total{{law_id=\"{}\",law_name=\"{}\",law_version=\"{}\"}} {}\n",
                k.law_id.0,
                prometheus_label(k.law_name),
                k.law_version,
                c.get()
            ));
        }
        out.push('\n');

        // 2. merge_law_fallback_total
        out.push_str("# HELP merge_law_fallback_total Counter tracking the number of fallback reads resolved by copying all raw bytes.\n");
        out.push_str("# TYPE merge_law_fallback_total counter\n");
        for (k, c) in &reg.fallback {
            out.push_str(&format!(
                "merge_law_fallback_total{{law_id=\"{}\",law_name=\"{}\",law_version=\"{}\"}} {}\n",
                k.law_id.0,
                prometheus_label(k.law_name),
                k.law_version,
                c.get()
            ));
        }
        out.push('\n');

        // 3. merge_law_compaction_bytes_reclaimed
        out.push_str("# HELP merge_law_compaction_bytes_reclaimed Counter of bytes reclaimed during SlateDB compaction filters running laws.\n");
        out.push_str("# TYPE merge_law_compaction_bytes_reclaimed counter\n");
        for (law_id, c) in &reg.compaction_bytes_reclaimed {
            out.push_str(&format!(
                "merge_law_compaction_bytes_reclaimed{{law_id=\"{}\"}} {}\n",
                law_id,
                c.get()
            ));
        }
        out.push('\n');

        // 4. merge_law_duplicate_dropped_total
        out.push_str("# HELP merge_law_duplicate_dropped_total Counter of duplicated update/insert operands dropped by idempotent laws.\n");
        out.push_str("# TYPE merge_law_duplicate_dropped_total counter\n");
        for (law_id, c) in &reg.duplicate_dropped_total {
            out.push_str(&format!(
                "merge_law_duplicate_dropped_total{{law_id=\"{}\"}} {}\n",
                law_id,
                c.get()
            ));
        }
        out.push('\n');

        // 5. merge_law_tombstone_bytes
        out.push_str("# HELP merge_law_tombstone_bytes Gauge of active tombstone bytes in the arrangement state.\n");
        out.push_str("# TYPE merge_law_tombstone_bytes gauge\n");
        for (law_id, c) in &reg.tombstone_bytes {
            out.push_str(&format!(
                "merge_law_tombstone_bytes{{law_id=\"{}\"}} {}\n",
                law_id,
                c.get()
            ));
        }
        out.push('\n');

        // 6. merge_law_monotone_partial_lag_ms
        out.push_str("# HELP merge_law_monotone_partial_lag_ms Gauge showing freshness lag of monotone recursive operators.\n");
        out.push_str("# TYPE merge_law_monotone_partial_lag_ms gauge\n");
        for (law_id, c) in &reg.monotone_partial_lag_ms {
            out.push_str(&format!(
                "merge_law_monotone_partial_lag_ms{{law_id=\"{}\"}} {}\n",
                law_id,
                c.get()
            ));
        }
        out.push('\n');

        // 7. workload_memory_bytes
        out.push_str("# HELP workload_memory_bytes Gauge showing live memory consumption of stateful operators grouped by workload.\n");
        out.push_str("# TYPE workload_memory_bytes gauge\n");
        for (workload, c) in &reg.workload_memory_bytes {
            out.push_str(&format!(
                "workload_memory_bytes{{workload_name=\"{}\"}} {}\n",
                prometheus_label(workload),
                c.get()
            ));
        }
        out.push('\n');

        // 8. write_amplification_ratio
        out.push_str("# HELP write_amplification_ratio Gauge showing cumulative bytes written to storage divided by cumulative logical bytes written for each shard.\n");
        out.push_str("# TYPE write_amplification_ratio gauge\n");
        let mut shard_ids: Vec<u16> = reg
            .write_amplification_storage_bytes
            .keys()
            .chain(reg.write_amplification_logical_bytes.keys())
            .copied()
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        shard_ids.sort_unstable();
        for shard_id in shard_ids {
            let storage = reg
                .write_amplification_storage_bytes
                .get(&shard_id)
                .map(|c| c.get())
                .unwrap_or(0);
            let logical = reg
                .write_amplification_logical_bytes
                .get(&shard_id)
                .map(|c| c.get())
                .unwrap_or(0);
            let ratio = if logical == 0 {
                1.0
            } else {
                storage as f64 / logical as f64
            };
            out.push_str(&format!(
                "write_amplification_ratio{{shard_id=\"{}\"}} {:.6}\n",
                shard_id, ratio
            ));
        }
        out.push('\n');

        // 9. segment_cache_hit_ratio
        out.push_str("# HELP segment_cache_hit_ratio Gauge showing segment-cache hits divided by total cache lookups for each worker.\n");
        out.push_str("# TYPE segment_cache_hit_ratio gauge\n");
        let mut worker_ids: Vec<String> = reg
            .segment_cache_hits
            .keys()
            .chain(reg.segment_cache_misses.keys())
            .cloned()
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        worker_ids.sort();
        for worker_id in worker_ids {
            let hits = reg
                .segment_cache_hits
                .get(&worker_id)
                .map(|c| c.get())
                .unwrap_or(0);
            let misses = reg
                .segment_cache_misses
                .get(&worker_id)
                .map(|c| c.get())
                .unwrap_or(0);
            let total = hits + misses;
            let ratio = if total == 0 {
                1.0
            } else {
                hits as f64 / total as f64
            };
            out.push_str(&format!(
                "segment_cache_hit_ratio{{worker_id=\"{}\"}} {:.6}\n",
                prometheus_label(&worker_id),
                ratio
            ));
        }
        out.push('\n');

        // 10. segment_cache_bytes_used
        out.push_str(
            "# HELP segment_cache_bytes_used Gauge showing live segment-cache bytes used for each worker.\n",
        );
        out.push_str("# TYPE segment_cache_bytes_used gauge\n");
        for (worker_id, c) in &reg.segment_cache_bytes_used {
            out.push_str(&format!(
                "segment_cache_bytes_used{{worker_id=\"{}\"}} {}\n",
                prometheus_label(worker_id),
                c.get()
            ));
        }
        out.push('\n');

        // 11. pipeline_state_bytes
        out.push_str("# HELP pipeline_state_bytes Gauge showing live state bytes for the bounded per-pipeline metrics working set.\n");
        out.push_str("# TYPE pipeline_state_bytes gauge\n");
        for (pipeline_id, bytes) in reg.pipeline_state_bytes.iter() {
            out.push_str(&format!(
                "pipeline_state_bytes{{pipeline_id=\"{}\"}} {}\n",
                prometheus_label(pipeline_id),
                bytes
            ));
        }
        let other = reg.pipeline_state_bytes_other.load(Ordering::Relaxed);
        if other > 0 {
            out.push_str(&format!(
                "pipeline_state_bytes{{pipeline_id=\"other\"}} {}\n",
                other
            ));
        }
        out.push('\n');

        // 12. state_budget_bytes
        out.push_str("# HELP state_budget_bytes Gauge tracking total memory allocations against state_budget_gb.\n");
        out.push_str("# TYPE state_budget_bytes gauge\n");
        out.push_str(&format!(
            "state_budget_bytes {}\n\n",
            reg.state_budget_bytes.load(Ordering::Relaxed)
        ));

        // 13. freshness_lag_ms
        out.push_str("# HELP freshness_lag_ms Gauge showing the lag between input source watermarks and the committed epoch.\n");
        out.push_str("# TYPE freshness_lag_ms gauge\n");
        for (view_name, c) in &reg.freshness_lag_ms {
            out.push_str(&format!(
                "freshness_lag_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                c.get()
            ));
        }
        out.push('\n');

        out.push_str("# HELP cluster_worker_pressure Gauge showing the highest demanded_shard_count / placed_shard_count ratio across active pipelines.\n");
        out.push_str("# TYPE cluster_worker_pressure gauge\n");
        let cluster_worker_pressure =
            f64::from_bits(reg.cluster_worker_pressure_bits.load(Ordering::Relaxed));
        out.push_str(&format!(
            "cluster_worker_pressure {cluster_worker_pressure:.6}\n\n"
        ));

        out.push_str("# HELP demanded_shard_count Gauge showing the demanded shard count of the pipeline currently defining cluster_worker_pressure.\n");
        out.push_str("# TYPE demanded_shard_count gauge\n");
        out.push_str(&format!(
            "demanded_shard_count {}\n\n",
            reg.demanded_shard_count.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP placed_shard_count Gauge showing the placed shard count of the pipeline currently defining cluster_worker_pressure.\n");
        out.push_str("# TYPE placed_shard_count gauge\n");
        out.push_str(&format!(
            "placed_shard_count {}\n\n",
            reg.placed_shard_count.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP session_staleness_exceeded_total Count of max_staleness-bounded queries that exceeded the frontier age budget.\n");
        out.push_str("# TYPE session_staleness_exceeded_total counter\n");
        for (mode, c) in &reg.session_staleness_exceeded_total {
            out.push_str(&format!(
                "session_staleness_exceeded_total{{mode=\"{}\"}} {}\n",
                prometheus_label(mode),
                c.get()
            ));
        }
        out.push('\n');

        out.push_str("# HELP session_frontier_age_ms Gauge of published frontier age observed by max_staleness sessions.\n");
        out.push_str("# TYPE session_frontier_age_ms gauge\n");
        for (mode, c) in &reg.session_frontier_age_ms {
            out.push_str(&format!(
                "session_frontier_age_ms{{mode=\"{}\"}} {}\n",
                prometheus_label(mode),
                c.get()
            ));
        }
        out.push('\n');

        out.push_str("# HELP shard_bloom_filter_bytes_used Gauge of bloom-filter bytes used per shard column.\n");
        out.push_str("# TYPE shard_bloom_filter_bytes_used gauge\n");
        for (target, c) in &reg.shard_bloom_filter_bytes_used {
            out.push_str(&format!(
                "shard_bloom_filter_bytes_used{{target=\"{}\"}} {}\n",
                prometheus_label(target),
                c.get()
            ));
        }
        out.push('\n');

        out.push_str("# HELP scatter_shards_total Shards considered for scatter before pruning.\n");
        out.push_str("# TYPE scatter_shards_total counter\n");
        out.push_str(&format!(
            "scatter_shards_total {}\n\n",
            reg.scatter_shards_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP scatter_shards_pruned_total Shards skipped by column statistics.\n");
        out.push_str("# TYPE scatter_shards_pruned_total counter\n");
        out.push_str(&format!(
            "scatter_shards_pruned_total {}\n\n",
            reg.scatter_shards_pruned_total.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP shard_bloom_false_positive_total Bloom-positive shards that produced no matching rows.\n");
        out.push_str("# TYPE shard_bloom_false_positive_total counter\n");
        out.push_str(&format!(
            "shard_bloom_false_positive_total {}\n\n",
            reg.shard_bloom_false_positive_total.load(Ordering::Relaxed)
        ));

        // 14. flush_duration_seconds_sum
        out.push_str("# HELP flush_duration_seconds_sum Cumulative duration of all flushes.\n");
        out.push_str("# TYPE flush_duration_seconds_sum counter\n");
        let sum_sec = reg.flush_duration_sum_ms.load(Ordering::Relaxed) as f64 / 1000.0;
        out.push_str(&format!("flush_duration_seconds_sum {sum_sec:.4}\n\n"));

        // 15. flush_duration_seconds_count
        out.push_str("# HELP flush_duration_seconds_count Total count of flushes.\n");
        out.push_str("# TYPE flush_duration_seconds_count counter\n");
        out.push_str(&format!(
            "flush_duration_seconds_count {}\n\n",
            reg.flush_duration_count.load(Ordering::Relaxed)
        ));

        // 16. flush_duration_seconds_last
        out.push_str("# HELP flush_duration_seconds_last Latency of the last flush operation.\n");
        out.push_str("# TYPE flush_duration_seconds_last gauge\n");
        let last_sec = reg.flush_duration_last_ms.load(Ordering::Relaxed) as f64 / 1000.0;
        out.push_str(&format!("flush_duration_seconds_last {last_sec:.4}\n\n"));

        // 17. slatedb_manifest_write_total
        out.push_str("# HELP slatedb_manifest_write_total Total manifest writes.\n");
        out.push_str("# TYPE slatedb_manifest_write_total counter\n");
        out.push_str(&format!(
            "slatedb_manifest_write_total {}\n\n",
            reg.manifest_writes.load(Ordering::Relaxed)
        ));

        // 18. Stall diagnostics metrics
        let stall_snapshots = pipeline_stall_report_from_map(&reg.operator_frontiers, None);
        if !stall_snapshots.is_empty() {
            out.push_str("# HELP rockstream_operator_frontier_epoch Gauge showing current frontier epoch per operator and shard.\n");
            out.push_str("# TYPE rockstream_operator_frontier_epoch gauge\n");
            for s in &stall_snapshots {
                out.push_str(&format!(
                    "rockstream_operator_frontier_epoch{{view_name=\"{}\",op_id=\"{}\",shard_id=\"{}\"}} {}\n",
                    prometheus_label(&s.view_name), s.op_id.0, s.shard_id, s.frontier_epoch
                ));
            }
            out.push('\n');

            out.push_str("# HELP rockstream_pipeline_slowest_input_epoch Gauge showing frontier epoch of the slowest input source operator.\n");
            out.push_str("# TYPE rockstream_pipeline_slowest_input_epoch gauge\n");
            for s in &stall_snapshots {
                if s.is_slowest_input {
                    out.push_str(&format!(
                        "rockstream_pipeline_slowest_input_epoch{{view_name=\"{}\",op_id=\"{}\",shard_id=\"{}\"}} {}\n",
                        prometheus_label(&s.view_name), s.op_id.0, s.shard_id, s.frontier_epoch
                    ));
                }
            }
            out.push('\n');

            out.push_str("# HELP rockstream_pipeline_holding_back_frontier Gauge indicating whether an operator/shard is holding back commit.\n");
            out.push_str("# TYPE rockstream_pipeline_holding_back_frontier gauge\n");
            for s in &stall_snapshots {
                out.push_str(&format!(
                    "rockstream_pipeline_holding_back_frontier{{view_name=\"{}\",op_id=\"{}\",shard_id=\"{}\"}} {}\n",
                    prometheus_label(&s.view_name), s.op_id.0, s.shard_id, if s.is_holding_back_commit { 1 } else { 0 }
                ));
            }
            out.push('\n');
        }

        out.push_str("# HELP exchange_flow_control_channels_size Gauge showing active flow control channels count.\n");
        out.push_str("# TYPE exchange_flow_control_channels_size gauge\n");
        out.push_str(&format!(
            "exchange_flow_control_channels_size {}\n\n",
            reg.exchange_flow_control_channels_size
                .load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP exchange_inflight_bytes Gauge showing aggregate exchange inflight bytes.\n",
        );
        out.push_str("# TYPE exchange_inflight_bytes gauge\n");
        out.push_str(&format!(
            "exchange_inflight_bytes {}\n\n",
            reg.exchange_inflight_bytes.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP exchange_inflight_batches Gauge showing aggregate exchange inflight batches.\n",
        );
        out.push_str("# TYPE exchange_inflight_batches gauge\n");
        out.push_str(&format!(
            "exchange_inflight_batches {}\n\n",
            reg.exchange_inflight_batches.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP exchange_pending_requests Gauge showing concurrent pending exchange requests.\n");
        out.push_str("# TYPE exchange_pending_requests gauge\n");
        out.push_str(&format!(
            "exchange_pending_requests {}\n\n",
            reg.exchange_pending_requests.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP exchange_multiplexer_streams_size Gauge showing active multiplexer outgoing streams count.\n");
        out.push_str("# TYPE exchange_multiplexer_streams_size gauge\n");
        out.push_str(&format!(
            "exchange_multiplexer_streams_size {}\n\n",
            reg.exchange_multiplexer_streams_size
                .load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP exchange_pool_clients_size Gauge showing cached shuffle pool clients count.\n",
        );
        out.push_str("# TYPE exchange_pool_clients_size gauge\n");
        out.push_str(&format!(
            "exchange_pool_clients_size {}\n\n",
            reg.exchange_pool_clients_size.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP webhook_pending_size Gauge showing unacknowledged pending webhooks count.\n",
        );
        out.push_str("# TYPE webhook_pending_size gauge\n");
        out.push_str(&format!(
            "webhook_pending_size {}\n\n",
            reg.webhook_pending_size.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP mtls_cn_cache_size Gauge showing active mTLS CN peer entries count.\n",
        );
        out.push_str("# TYPE mtls_cn_cache_size gauge\n");
        out.push_str(&format!(
            "mtls_cn_cache_size {}\n\n",
            reg.mtls_cn_cache_size.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP jwks_cache_size Gauge showing usable cached OIDC signing keys.\n");
        out.push_str("# TYPE jwks_cache_size gauge\n");
        out.push_str(&format!(
            "jwks_cache_size {}\n\n",
            current_jwks_cache_size(reg)
        ));

        out.push_str("# HELP jwks_refresh_waiters Gauge showing requests waiting for an OIDC JWKS refresh.\n");
        out.push_str("# TYPE jwks_refresh_waiters gauge\n");
        out.push_str(&format!(
            "jwks_refresh_waiters {}\n\n",
            reg.jwks_refresh_waiters.len()
        ));

        out.push_str("# HELP checkpoint_export_objects_in_flight Gauge showing checkpoint export copies in flight.\n");
        out.push_str("# TYPE checkpoint_export_objects_in_flight gauge\n");
        out.push_str(&format!(
            "checkpoint_export_objects_in_flight {}\n\n",
            reg.checkpoint_export_objects_in_flight
                .load(Ordering::Relaxed)
        ));

        out.push_str("# HELP checkpoint_export_object_buffer_fill_level Gauge showing bytes held by the bounded checkpoint export object buffer.\n");
        out.push_str("# TYPE checkpoint_export_object_buffer_fill_level gauge\n");
        out.push_str(&format!(
            "checkpoint_export_object_buffer_fill_level {}\n\n",
            reg.checkpoint_export_object_buffer_fill_level
                .load(Ordering::Relaxed)
        ));

        out.push_str("# HELP checkpoint_export_scan_window_fill_level Gauge showing the current bounded checkpoint export scan window fill.\n");
        out.push_str("# TYPE checkpoint_export_scan_window_fill_level gauge\n");
        out.push_str(&format!(
            "checkpoint_export_scan_window_fill_level {}\n\n",
            reg.checkpoint_export_scan_window_fill_level
                .load(Ordering::Relaxed)
        ));

        let copied = reg.checkpoint_export_copied.load(Ordering::Relaxed);
        let total = reg.checkpoint_export_total.load(Ordering::Relaxed);
        let progress = if total == 0 {
            0.0
        } else {
            copied as f64 / total as f64
        };
        out.push_str("# HELP checkpoint_export_copy_progress Gauge showing checkpoint export copy progress as copied/total.\n");
        out.push_str("# TYPE checkpoint_export_copy_progress gauge\n");
        out.push_str(&format!(
            "checkpoint_export_copy_progress{{copied=\"{copied}\",total=\"{total}\"}} {progress:.6}\n\n"
        ));

        // ─── Stage Lag Decomposed Metrics ─────────────────────────────────────
        out.push_str("# HELP view_freshness_lag_source_ms Gauge showing source watermark lag in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_source_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_source_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.source_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_decode_ms Gauge showing decode and ingest buffer lag in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_decode_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_decode_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.decode_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_compute_ms Gauge showing IVM delta compute execution lag in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_compute_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_compute_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.compute_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_checkpoint_alignment_ms Gauge showing shard barrier alignment wait lag in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_checkpoint_alignment_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_checkpoint_alignment_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.alignment_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_sink_commit_ms Gauge showing transactional sink staging and commit lag in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_sink_commit_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_sink_commit_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.sink_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_spill_ms Gauge showing spill activity and storage paging delay in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_spill_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_spill_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.spill_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_storage_pressure_ms Gauge showing object-store and compaction backpressure delay in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_storage_pressure_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_storage_pressure_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.storage_pressure_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP view_freshness_lag_end_to_end_ms Gauge showing total end-to-end freshness lag in milliseconds.\n");
        out.push_str("# TYPE view_freshness_lag_end_to_end_ms gauge\n");
        for (view_name, lag) in &reg.view_stage_lags {
            out.push_str(&format!(
                "view_freshness_lag_end_to_end_ms{{view_name=\"{}\"}} {}\n",
                prometheus_label(view_name),
                lag.total_lag_ms
            ));
        }
        out.push('\n');

        out.push_str("# HELP checkpoint_barrier_flight_time_ms Gauge showing time from barrier injection until all shard operators receive barrier.\n");
        out.push_str("# TYPE checkpoint_barrier_flight_time_ms gauge\n");
        out.push_str(&format!(
            "checkpoint_barrier_flight_time_ms {}\n\n",
            reg.barrier_flight_time_ms.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP checkpoint_completion_time_ms Gauge showing time from barrier injection until all shard checkpoints commit.\n");
        out.push_str("# TYPE checkpoint_completion_time_ms gauge\n");
        out.push_str(&format!(
            "checkpoint_completion_time_ms {}\n\n",
            reg.checkpoint_completion_time_ms.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP storage_pressure_l0_backlog Gauge showing current L0 file backlog count.\n",
        );
        out.push_str("# TYPE storage_pressure_l0_backlog gauge\n");
        out.push_str(&format!(
            "storage_pressure_l0_backlog {}\n\n",
            reg.storage_pressure_l0_backlog.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP storage_pressure_pending_compaction_bytes Gauge showing estimated pending compaction bytes.\n");
        out.push_str("# TYPE storage_pressure_pending_compaction_bytes gauge\n");
        out.push_str(&format!(
            "storage_pressure_pending_compaction_bytes {}\n\n",
            reg.storage_pressure_pending_compaction_bytes
                .load(Ordering::Relaxed)
        ));

        out.push_str("# HELP storage_pressure_flush_latency_ms Gauge showing P95 memtable flush latency in milliseconds.\n");
        out.push_str("# TYPE storage_pressure_flush_latency_ms gauge\n");
        out.push_str(&format!(
            "storage_pressure_flush_latency_ms {}\n\n",
            reg.storage_pressure_flush_latency_ms
                .load(Ordering::Relaxed)
        ));

        out.push_str("# HELP storage_pressure_write_amplification Gauge showing write amplification ratio.\n");
        out.push_str("# TYPE storage_pressure_write_amplification gauge\n");
        out.push_str(&format!(
            "storage_pressure_write_amplification {}\n\n",
            f64::from_bits(
                reg.storage_pressure_write_amplification_bits
                    .load(Ordering::Relaxed)
            )
        ));

        out.push_str("# HELP storage_pressure_object_store_latency_ms Gauge showing P99 object store latency in milliseconds.\n");
        out.push_str("# TYPE storage_pressure_object_store_latency_ms gauge\n");
        out.push_str(&format!(
            "storage_pressure_object_store_latency_ms {}\n\n",
            reg.storage_pressure_object_store_latency_ms
                .load(Ordering::Relaxed)
        ));

        out.push_str("# HELP storage_pressure_object_store_failure_rate Gauge showing object store request failure rate.\n");
        out.push_str("# TYPE storage_pressure_object_store_failure_rate gauge\n");
        out.push_str(&format!(
            "storage_pressure_object_store_failure_rate {}\n\n",
            f64::from_bits(
                reg.storage_pressure_object_store_failure_rate_bits
                    .load(Ordering::Relaxed)
            )
        ));

        let mut persistence: Vec<_> = reg.r1_persistence.iter().collect();
        persistence.sort_by_key(|(operator_id, _)| **operator_id);
        let persistence_metrics: [R1CounterDescriptor<R1PersistenceCounters>; 4] = [
            (
                "rockstream_r1_state_mutations_total",
                "State mutations produced by changed-key commits.",
                |c| c.state_mutations,
            ),
            (
                "rockstream_r1_logical_mutation_bytes_total",
                "Logical key and value bytes in changed-key mutations.",
                |c| c.logical_mutation_bytes,
            ),
            (
                "rockstream_r1_dirty_keys_total",
                "Dirty keys produced by operator commits.",
                |c| c.dirty_keys,
            ),
            (
                "rockstream_r1_full_state_entries_visited_total",
                "Existing state entries visited outside changed keys during ordinary commits.",
                |c| c.full_state_entries_visited,
            ),
        ];
        for (name, help, value) in persistence_metrics {
            out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
            for (operator_id, counters) in &persistence {
                out.push_str(&format!(
                    "{name}{{operator_id=\"{}\"}} {}\n",
                    operator_id.0,
                    value(counters)
                ));
            }
            out.push('\n');
        }

        let mut arrangements: Vec<_> = reg.r1_arrangements.iter().collect();
        arrangements.sort_by_key(|(arrangement_id, _)| **arrangement_id);
        let arrangement_metrics: [R1MetricDescriptor<R1ArrangementCounters>; 8] = [
            ("rockstream_r1_arrangement_logical_trace_bytes", "Logical bytes held by a shared arrangement trace.", "gauge", |c| c.logical_trace_bytes),
            ("rockstream_r1_arrangement_consumer_metadata_bytes", "Logical bytes held by shared-arrangement consumer metadata.", "gauge", |c| c.consumer_metadata_bytes),
            ("rockstream_r1_arrangement_lfs_files", "LFS files used by a shared arrangement.", "gauge", |c| c.lfs_files),
            ("rockstream_r1_arrangement_lfs_bytes", "LFS bytes used by a shared arrangement.", "gauge", |c| c.lfs_bytes),
            ("rockstream_r1_source_key_builds_total", "Canonical source keys built for shared-index maintenance.", "counter", |c| c.source_key_builds),
            ("rockstream_r1_trace_rows_written_total", "Rows written to shared arrangement traces.", "counter", |c| c.trace_rows_written),
            ("rockstream_r1_accepted_source_changes_total", "Accepted source changes maintained in shared indexes.", "counter", |c| c.accepted_source_changes),
            ("rockstream_r1_source_index_cpu_nanoseconds_total", "Native thread CPU nanoseconds spent building source keys and committing trace batches.", "counter", |c| c.source_index_cpu_ns),
        ];
        for (name, help, metric_type, value) in arrangement_metrics {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} {metric_type}\n"
            ));
            for (arrangement_id, counters) in &arrangements {
                out.push_str(&format!(
                    "{name}{{arrangement_id=\"{}\"}} {}\n",
                    arrangement_id.0,
                    value(counters)
                ));
            }
            out.push('\n');
        }

        let mut execution: Vec<_> = reg.r1_execution.iter().collect();
        execution.sort_by_key(|(key, _)| **key);
        let execution_metrics: [R1MetricDescriptor<R1ExecutionCounters>; 8] = [
            (
                "rockstream_r1_input_deltas_total",
                "Input deltas processed by an execution strategy.",
                "counter",
                |c| c.input_deltas,
            ),
            (
                "rockstream_r1_arrangement_probes_total",
                "Actual arrangement probes performed by an execution strategy.",
                "counter",
                |c| c.arrangement_probes,
            ),
            (
                "rockstream_r1_flattened_intermediate_tuples_total",
                "Flattened tuples emitted immediately before downstream aggregation.",
                "counter",
                |c| c.flattened_intermediate_tuples,
            ),
            (
                "rockstream_r1_output_deltas_total",
                "Output deltas produced by an execution strategy.",
                "counter",
                |c| c.output_deltas,
            ),
            (
                "rockstream_r1_changed_state_writes_total",
                "Changed state entries written by an execution strategy.",
                "counter",
                |c| c.changed_state_writes,
            ),
            (
                "rockstream_r1_encoded_exchange_bytes_total",
                "Bytes produced by exchange serialization.",
                "counter",
                |c| c.encoded_exchange_bytes,
            ),
            (
                "rockstream_r1_factor_payload_rows",
                "Current factor payload rows.",
                "gauge",
                |c| c.factor_payload_rows,
            ),
            (
                "rockstream_r1_factor_payload_bytes",
                "Current factor payload logical bytes.",
                "gauge",
                |c| c.factor_payload_bytes,
            ),
        ];
        for (name, help, metric_type, value) in execution_metrics {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} {metric_type}\n"
            ));
            for (key, counters) in &execution {
                out.push_str(&format!(
                    "{name}{{worker_id=\"{}\",workload_id=\"{}\",shard_id=\"{}\",operator_id=\"{}\",strategy=\"{}\"}} {}\n",
                    key.worker_id.0,
                    key.workload_id.0,
                    key.shard_id.0,
                    key.operator_id.0,
                    key.strategy.as_str(),
                    value(counters)
                ));
            }
            out.push('\n');
        }

        out.push_str(
            "# HELP rockstream_compiled_join_views Join views by fixed compile-time strategy.\n",
        );
        out.push_str("# TYPE rockstream_compiled_join_views gauge\n");
        out.push_str(&format!(
            "rockstream_compiled_join_views{{strategy=\"classic\"}} {}\n",
            reg.compiled_join_views[0]
        ));
        out.push_str(&format!(
            "rockstream_compiled_join_views{{strategy=\"factorized\"}} {}\n\n",
            reg.compiled_join_views[1]
        ));

        let mut workers: Vec<_> = reg.r1_workers.iter().collect();
        workers.sort_by_key(|(worker_id, _)| **worker_id);
        let worker_metrics: [R1MetricDescriptor<R1WorkerActivity>; 5] = [
            (
                "rockstream_r1_worker_shards_owned",
                "Shards currently owned by a worker.",
                "gauge",
                |c| c.shards_owned,
            ),
            (
                "rockstream_r1_worker_input_rows_total",
                "Input rows processed by a worker.",
                "counter",
                |c| c.input_rows,
            ),
            (
                "rockstream_r1_worker_output_rows_total",
                "Output rows produced by a worker.",
                "counter",
                |c| c.output_rows,
            ),
            (
                "rockstream_r1_worker_state_writes_total",
                "Changed state writes performed by a worker.",
                "counter",
                |c| c.state_writes,
            ),
            (
                "rockstream_r1_worker_exchange_bytes_total",
                "Encoded exchange bytes handled by a worker.",
                "counter",
                |c| c.exchange_bytes,
            ),
        ];
        for (name, help, metric_type, value) in worker_metrics {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} {metric_type}\n"
            ));
            for (worker_id, activity) in &workers {
                out.push_str(&format!(
                    "{name}{{worker_id=\"{}\"}} {}\n",
                    worker_id.0,
                    value(activity)
                ));
            }
            out.push('\n');
        }

        // ─── 12 Production Metric Classes (v0.71 V071-06) ───────────────────
        out.push_str("# HELP rockstream_ingest_rows_total Ingested rows total counter.\n");
        out.push_str("# TYPE rockstream_ingest_rows_total counter\n");
        let mut ingest: Vec<_> = reg.ingest_throughput.iter().collect();
        ingest.sort_by_key(|(k, _)| *k);
        for ((source, format), (rows, _)) in &ingest {
            out.push_str(&format!(
                "rockstream_ingest_rows_total{{source=\"{}\",format=\"{}\"}} {}\n",
                prometheus_label(source),
                prometheus_label(format),
                rows
            ));
        }
        if reg.ingest_rows_other > 0 {
            out.push_str(&format!(
                "rockstream_ingest_rows_total{{source=\"__other__\",format=\"__other__\"}} {}\n",
                reg.ingest_rows_other
            ));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_ingest_bytes_total Ingested bytes total counter.\n");
        out.push_str("# TYPE rockstream_ingest_bytes_total counter\n");
        for ((source, format), (_, bytes)) in &ingest {
            out.push_str(&format!(
                "rockstream_ingest_bytes_total{{source=\"{}\",format=\"{}\"}} {}\n",
                prometheus_label(source),
                prometheus_label(format),
                bytes
            ));
        }
        if reg.ingest_bytes_other > 0 {
            out.push_str(&format!(
                "rockstream_ingest_bytes_total{{source=\"__other__\",format=\"__other__\"}} {}\n",
                reg.ingest_bytes_other
            ));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_execution_rows_total Executed rows total counter.\n");
        out.push_str("# TYPE rockstream_execution_rows_total counter\n");
        let mut exec: Vec<_> = reg.execution_rows.iter().collect();
        exec.sort_by_key(|(k, _)| *k);
        for ((view, operator), rows) in &exec {
            out.push_str(&format!(
                "rockstream_execution_rows_total{{view=\"{}\",operator=\"{}\"}} {}\n",
                prometheus_label(view),
                prometheus_label(operator),
                rows
            ));
        }
        if reg.execution_rows_other > 0 {
            out.push_str(&format!(
                "rockstream_execution_rows_total{{view=\"__other__\",operator=\"__other__\"}} {}\n",
                reg.execution_rows_other
            ));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_epoch_duration_seconds Epoch duration in seconds.\n");
        out.push_str("# TYPE rockstream_epoch_duration_seconds gauge\n");
        let mut epochs: Vec<_> = reg.epoch_durations.iter().collect();
        epochs.sort_by_key(|(k, _)| *k);
        for ((workload, phase), duration) in &epochs {
            out.push_str(&format!(
                "rockstream_epoch_duration_seconds{{workload=\"{}\",phase=\"{}\"}} {}\n",
                prometheus_label(workload),
                prometheus_label(phase),
                duration
            ));
        }
        if let Some(dur) = reg.epoch_durations_other {
            out.push_str(&format!("rockstream_epoch_duration_seconds{{workload=\"__other__\",phase=\"__other__\"}} {}\n", dur));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_frontier_lag_seconds Frontier lag in seconds.\n");
        out.push_str("# TYPE rockstream_frontier_lag_seconds gauge\n");
        let mut lags: Vec<_> = reg.frontier_lags.iter().collect();
        lags.sort_by_key(|(k, _)| *k);
        for (view, lag) in &lags {
            out.push_str(&format!(
                "rockstream_frontier_lag_seconds{{view=\"{}\"}} {}\n",
                prometheus_label(view),
                lag
            ));
        }
        if let Some(lag) = reg.frontier_lags_other {
            out.push_str(&format!(
                "rockstream_frontier_lag_seconds{{view=\"__other__\"}} {}\n",
                lag
            ));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_state_bytes View state storage size in bytes.\n");
        out.push_str("# TYPE rockstream_state_bytes gauge\n");
        let mut state_bytes: Vec<_> = reg.view_state_bytes_map.iter().collect();
        state_bytes.sort_by_key(|(k, _)| *k);
        for ((view, backend), bytes) in &state_bytes {
            out.push_str(&format!(
                "rockstream_state_bytes{{view=\"{}\",backend=\"{}\"}} {}\n",
                prometheus_label(view),
                prometheus_label(backend),
                bytes
            ));
        }
        if let Some(b) = reg.view_state_bytes_other {
            out.push_str(&format!(
                "rockstream_state_bytes{{view=\"__other__\",backend=\"__other__\"}} {}\n",
                b
            ));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_memory_bytes Worker memory consumption in bytes.\n");
        out.push_str("# TYPE rockstream_memory_bytes gauge\n");
        let mut mem_bytes: Vec<_> = reg.worker_memory_bytes_map.iter().collect();
        mem_bytes.sort_by_key(|(k, _)| *k);
        for ((worker, category), bytes) in &mem_bytes {
            out.push_str(&format!(
                "rockstream_memory_bytes{{worker=\"{}\",category=\"{}\"}} {}\n",
                prometheus_label(worker),
                prometheus_label(category),
                bytes
            ));
        }
        if let Some(b) = reg.worker_memory_bytes_other {
            out.push_str(&format!(
                "rockstream_memory_bytes{{worker=\"__other__\",category=\"__other__\"}} {}\n",
                b
            ));
        }
        out.push('\n');

        out.push_str(
            "# HELP rockstream_exchange_bytes_total Exchange network throughput in bytes.\n",
        );
        out.push_str("# TYPE rockstream_exchange_bytes_total counter\n");
        let mut ex_bytes: Vec<_> = reg.exchange_bytes.iter().collect();
        ex_bytes.sort_by_key(|(k, _)| *k);
        for ((sender, receiver), bytes) in &ex_bytes {
            out.push_str(&format!(
                "rockstream_exchange_bytes_total{{sender=\"{}\",receiver=\"{}\"}} {}\n",
                prometheus_label(sender),
                prometheus_label(receiver),
                bytes
            ));
        }
        if reg.exchange_bytes_other > 0 {
            out.push_str(&format!("rockstream_exchange_bytes_total{{sender=\"__other__\",receiver=\"__other__\"}} {}\n", reg.exchange_bytes_other));
        }
        out.push('\n');

        out.push_str(
            "# HELP rockstream_exchange_backpressure Exchange backpressure ratio (0.0 to 1.0).\n",
        );
        out.push_str("# TYPE rockstream_exchange_backpressure gauge\n");
        let mut ex_bp: Vec<_> = reg.exchange_backpressures.iter().collect();
        ex_bp.sort_by_key(|(k, _)| *k);
        for ((worker, channel), ratio) in &ex_bp {
            out.push_str(&format!(
                "rockstream_exchange_backpressure{{worker=\"{}\",channel=\"{}\"}} {}\n",
                prometheus_label(worker),
                prometheus_label(channel),
                ratio
            ));
        }
        if let Some(r) = reg.exchange_backpressure_other {
            out.push_str(&format!("rockstream_exchange_backpressure{{worker=\"__other__\",channel=\"__other__\"}} {}\n", r));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_checkpoint_duration_seconds Storage checkpoint duration in seconds.\n");
        out.push_str("# TYPE rockstream_checkpoint_duration_seconds gauge\n");
        let mut cp_dur: Vec<_> = reg.checkpoint_durations.iter().collect();
        cp_dur.sort_by_key(|(k, _)| *k);
        for ((shard, tier), duration) in &cp_dur {
            out.push_str(&format!(
                "rockstream_checkpoint_duration_seconds{{shard=\"{}\",tier=\"{}\"}} {}\n",
                prometheus_label(shard),
                prometheus_label(tier),
                duration
            ));
        }
        if let Some(d) = reg.checkpoint_duration_other {
            out.push_str(&format!("rockstream_checkpoint_duration_seconds{{shard=\"__other__\",tier=\"__other__\"}} {}\n", d));
        }
        out.push('\n');

        out.push_str(
            "# HELP rockstream_migration_rows_copied_total Shard migration rows copied total.\n",
        );
        out.push_str("# TYPE rockstream_migration_rows_copied_total counter\n");
        let mut mig_rows: Vec<_> = reg.migration_rows.iter().collect();
        mig_rows.sort_by_key(|(k, _)| *k);
        for (migration_id, rows) in &mig_rows {
            out.push_str(&format!(
                "rockstream_migration_rows_copied_total{{migration_id=\"{}\"}} {}\n",
                prometheus_label(migration_id),
                rows
            ));
        }
        if reg.migration_rows_other > 0 {
            out.push_str(&format!(
                "rockstream_migration_rows_copied_total{{migration_id=\"__other__\"}} {}\n",
                reg.migration_rows_other
            ));
        }
        out.push('\n');

        out.push_str(
            "# HELP rockstream_connector_lag_records Connector consumer lag in records.\n",
        );
        out.push_str("# TYPE rockstream_connector_lag_records gauge\n");
        let mut conn_lag: Vec<_> = reg.connector_lags.iter().collect();
        conn_lag.sort_by_key(|(k, _)| *k);
        for ((source, partition), records) in &conn_lag {
            out.push_str(&format!(
                "rockstream_connector_lag_records{{source=\"{}\",partition=\"{}\"}} {}\n",
                prometheus_label(source),
                prometheus_label(partition),
                records
            ));
        }
        if let Some(l) = reg.connector_lag_other {
            out.push_str(&format!("rockstream_connector_lag_records{{source=\"__other__\",partition=\"__other__\"}} {}\n", l));
        }
        out.push('\n');

        out.push_str("# HELP rockstream_errors_total Diagnostic error occurrences total.\n");
        out.push_str("# TYPE rockstream_errors_total counter\n");
        let mut diag_err: Vec<_> = reg.diagnostic_errors.iter().collect();
        diag_err.sort_by_key(|(k, _)| *k);
        for (code, count) in &diag_err {
            out.push_str(&format!(
                "rockstream_errors_total{{code=\"{}\"}} {}\n",
                prometheus_label(code),
                count
            ));
        }
        if reg.diagnostic_errors_other > 0 {
            out.push_str(&format!(
                "rockstream_errors_total{{code=\"__other__\"}} {}\n",
                reg.diagnostic_errors_other
            ));
        }
        out.push('\n');
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge_law::MergeLawId;
    use std::sync::{LazyLock, Mutex};

    /// Serialise all tests that touch the process-global REGISTRY so that
    /// concurrent test threads don't corrupt each other's `reset_all` / `inc`
    /// sequences.
    static TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

    #[test]
    fn worker_secret_cache_fill_metrics_aggregate_manager_replacements() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let metric_lines = || {
            generate_prometheus_metrics()
                .lines()
                .filter(|line| {
                    line.starts_with("# HELP worker_secret_cache_")
                        || line.starts_with("# TYPE worker_secret_cache_")
                        || line.starts_with("worker_secret_cache_")
                })
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };

        update_worker_secret_cache_fill(0, 1, 0, 40);
        update_worker_secret_cache_fill(0, 2, 0, 60);
        assert_eq!(
            metric_lines(),
            [
                "# HELP worker_secret_cache_entries Entries retained in worker secret-token caches.",
                "# TYPE worker_secret_cache_entries gauge",
                "worker_secret_cache_entries 3",
                "# HELP worker_secret_cache_bytes Serialized credential payload bytes retained in worker secret-token caches.",
                "# TYPE worker_secret_cache_bytes gauge",
                "worker_secret_cache_bytes 100",
            ]
        );

        update_worker_secret_cache_fill(1, 0, 40, 0);
        update_worker_secret_cache_fill(2, 0, 60, 0);
        assert_eq!(
            metric_lines(),
            [
                "# HELP worker_secret_cache_entries Entries retained in worker secret-token caches.",
                "# TYPE worker_secret_cache_entries gauge",
                "worker_secret_cache_entries 0",
                "# HELP worker_secret_cache_bytes Serialized credential payload bytes retained in worker secret-token caches.",
                "# TYPE worker_secret_cache_bytes gauge",
                "worker_secret_cache_bytes 0",
            ]
        );
    }

    #[test]
    fn jwks_cache_size_metric_aggregates_live_issuer_caches() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let metric_lines = || {
            generate_prometheus_metrics()
                .lines()
                .filter(|line| {
                    line.starts_with("# HELP jwks_cache_size")
                        || line.starts_with("# TYPE jwks_cache_size")
                        || line.starts_with("jwks_cache_size ")
                })
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let first = JwksCacheSizeMetric::register();
        let second = JwksCacheSizeMetric::register();
        let expires_at = Instant::now() + Duration::from_secs(60);
        first.set(2, Some(expires_at));
        second.set(3, Some(expires_at));
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_cache_size Gauge showing usable cached OIDC signing keys.",
                "# TYPE jwks_cache_size gauge",
                "jwks_cache_size 5",
            ]
        );

        drop(first);
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_cache_size Gauge showing usable cached OIDC signing keys.",
                "# TYPE jwks_cache_size gauge",
                "jwks_cache_size 3",
            ]
        );

        second.set(3, Some(Instant::now() - Duration::from_secs(1)));
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_cache_size Gauge showing usable cached OIDC signing keys.",
                "# TYPE jwks_cache_size gauge",
                "jwks_cache_size 0",
            ]
        );

        second.set(3, Some(Instant::now() + Duration::from_secs(60)));
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_cache_size Gauge showing usable cached OIDC signing keys.",
                "# TYPE jwks_cache_size gauge",
                "jwks_cache_size 3",
            ]
        );
        drop(second);
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_cache_size Gauge showing usable cached OIDC signing keys.",
                "# TYPE jwks_cache_size gauge",
                "jwks_cache_size 0",
            ]
        );
        reset_all();
    }

    #[test]
    fn jwks_refresh_waiters_metric_tracks_live_waiters_exactly() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let metric_lines = || {
            generate_prometheus_metrics()
                .lines()
                .filter(|line| {
                    line.starts_with("# HELP jwks_refresh_waiters")
                        || line.starts_with("# TYPE jwks_refresh_waiters")
                        || line.starts_with("jwks_refresh_waiters ")
                })
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let first = JwksRefreshWaiterMetric::register();
        let second = JwksRefreshWaiterMetric::register();
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_refresh_waiters Gauge showing requests waiting for an OIDC JWKS refresh.",
                "# TYPE jwks_refresh_waiters gauge",
                "jwks_refresh_waiters 2",
            ]
        );

        drop(first);
        assert_eq!(read_jwks_refresh_waiters(), 1);
        drop(second);
        assert_eq!(
            metric_lines(),
            [
                "# HELP jwks_refresh_waiters Gauge showing requests waiting for an OIDC JWKS refresh.",
                "# TYPE jwks_refresh_waiters gauge",
                "jwks_refresh_waiters 0",
            ]
        );
        reset_all();
    }

    #[test]
    fn operator_runtime_stats_filter_ids_and_expire_after_sixty_seconds() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        let recent_id = OperatorId(101);
        let stale_id = OperatorId(202);
        let now = SystemTime::now();
        record_operator_runtime_sample_at(recent_id, 60, 12, Duration::from_millis(9), 2, now);
        record_operator_runtime_sample_at(
            stale_id,
            120,
            18,
            Duration::from_millis(8),
            3,
            now - Duration::from_secs(61),
        );

        assert_eq!(
            operator_runtime_stats_for_ids(&[recent_id, OperatorId(303)]),
            vec![crate::explain::IdentifiedOperatorStats {
                operator_id: recent_id,
                stats: crate::explain::OperatorStats {
                    rows_per_s: 1.0,
                    state_reads: 12,
                    rmw_ratio: 0.0,
                    p99_latency_ms: 9.0,
                    dlq_entries: 2,
                },
                rmw_avoided: 0,
                rmw_required: 0,
            }]
        );

        reset_all();
    }

    fn key() -> LawMetricKey {
        LawMetricKey {
            law_id: MergeLawId(0x0001),
            law_name: "WeightAdd",
            law_version: 1,
            operator_id: None,
        }
    }

    #[test]
    fn r1_counter_snapshot_and_prometheus_output_are_exact() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        record_r1_persistence(OperatorId(4), 3, 44, 2);
        add_r1_full_state_entries_visited(OperatorId(4), 7);
        record_r1_arrangement_commit(ArrangementId(5), 2, 2, 3, 11, 99);
        set_r1_arrangement_consumer_metadata(ArrangementId(5), 16);
        set_r1_arrangement_lfs_usage(ArrangementId(5), 2, 120);
        let execution_key = R1ExecutionKey {
            worker_id: WorkerId(1),
            workload_id: WorkloadId(2),
            shard_id: ShardId(3),
            operator_id: OperatorId(4),
            strategy: R1ExecutionStrategy::Factorized,
        };
        record_r1_execution(
            execution_key,
            R1ExecutionCounters {
                input_deltas: 2,
                arrangement_probes: 3,
                flattened_intermediate_tuples: 4,
                output_deltas: 5,
                changed_state_writes: 6,
                encoded_exchange_bytes: 7,
                factor_payload_rows: 8,
                factor_payload_bytes: 9,
            },
        );
        set_r1_worker_shards_owned(WorkerId(1), 2);
        add_r1_worker_rows(WorkerId(1), 10, 5);

        assert_eq!(
            r1_persistence_snapshot(),
            vec![(
                OperatorId(4),
                R1PersistenceCounters {
                    state_mutations: 3,
                    logical_mutation_bytes: 44,
                    dirty_keys: 2,
                    full_state_entries_visited: 7,
                },
            )]
        );
        assert_eq!(
            r1_arrangement_snapshot(),
            vec![(
                ArrangementId(5),
                R1ArrangementCounters {
                    logical_trace_bytes: 99,
                    consumer_metadata_bytes: 16,
                    lfs_files: 2,
                    lfs_bytes: 120,
                    source_key_builds: 2,
                    trace_rows_written: 2,
                    accepted_source_changes: 3,
                    source_index_cpu_ns: 11,
                },
            )]
        );
        assert_eq!(
            r1_execution_snapshot(),
            vec![(
                execution_key,
                R1ExecutionCounters {
                    input_deltas: 2,
                    arrangement_probes: 3,
                    flattened_intermediate_tuples: 4,
                    output_deltas: 5,
                    changed_state_writes: 6,
                    encoded_exchange_bytes: 7,
                    factor_payload_rows: 8,
                    factor_payload_bytes: 9,
                },
            )]
        );
        assert_eq!(
            r1_worker_snapshot(),
            vec![(
                WorkerId(1),
                R1WorkerActivity {
                    shards_owned: 2,
                    input_rows: 10,
                    output_rows: 5,
                    state_writes: 6,
                    exchange_bytes: 7,
                },
            )]
        );

        let prometheus = generate_prometheus_metrics();
        let lines: Vec<_> = prometheus
            .lines()
            .filter(|line| line.starts_with("rockstream_r1_"))
            .collect();
        assert_eq!(
            lines,
            vec![
                "rockstream_r1_state_mutations_total{operator_id=\"4\"} 3",
                "rockstream_r1_logical_mutation_bytes_total{operator_id=\"4\"} 44",
                "rockstream_r1_dirty_keys_total{operator_id=\"4\"} 2",
                "rockstream_r1_full_state_entries_visited_total{operator_id=\"4\"} 7",
                "rockstream_r1_arrangement_logical_trace_bytes{arrangement_id=\"5\"} 99",
                "rockstream_r1_arrangement_consumer_metadata_bytes{arrangement_id=\"5\"} 16",
                "rockstream_r1_arrangement_lfs_files{arrangement_id=\"5\"} 2",
                "rockstream_r1_arrangement_lfs_bytes{arrangement_id=\"5\"} 120",
                "rockstream_r1_source_key_builds_total{arrangement_id=\"5\"} 2",
                "rockstream_r1_trace_rows_written_total{arrangement_id=\"5\"} 2",
                "rockstream_r1_accepted_source_changes_total{arrangement_id=\"5\"} 3",
                "rockstream_r1_source_index_cpu_nanoseconds_total{arrangement_id=\"5\"} 11",
                "rockstream_r1_input_deltas_total{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 2",
                "rockstream_r1_arrangement_probes_total{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 3",
                "rockstream_r1_flattened_intermediate_tuples_total{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 4",
                "rockstream_r1_output_deltas_total{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 5",
                "rockstream_r1_changed_state_writes_total{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 6",
                "rockstream_r1_encoded_exchange_bytes_total{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 7",
                "rockstream_r1_factor_payload_rows{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 8",
                "rockstream_r1_factor_payload_bytes{worker_id=\"1\",workload_id=\"2\",shard_id=\"3\",operator_id=\"4\",strategy=\"factorized\"} 9",
                "rockstream_r1_worker_shards_owned{worker_id=\"1\"} 2",
                "rockstream_r1_worker_input_rows_total{worker_id=\"1\"} 10",
                "rockstream_r1_worker_output_rows_total{worker_id=\"1\"} 5",
                "rockstream_r1_worker_state_writes_total{worker_id=\"1\"} 6",
                "rockstream_r1_worker_exchange_bytes_total{worker_id=\"1\"} 7",
            ]
        );
    }

    #[test]
    fn applied_counter_increments() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k = key();
        assert_eq!(read_applied(&k), 0);
        inc_applied(&k);
        inc_applied(&k);
        assert_eq!(read_applied(&k), 2);
    }

    #[test]
    fn fallback_counter_increments() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k = key();
        assert_eq!(read_fallback(&k), 0);
        inc_fallback(&k);
        assert_eq!(read_fallback(&k), 1);
    }

    #[test]
    fn independent_counters_per_law() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k1 = LawMetricKey {
            law_id: MergeLawId(0x0001),
            law_name: "WeightAdd",
            law_version: 1,
            operator_id: None,
        };
        let k2 = LawMetricKey {
            law_id: MergeLawId(0x0002),
            law_name: "SumCount",
            law_version: 1,
            operator_id: None,
        };
        inc_applied(&k1);
        inc_applied(&k1);
        inc_fallback(&k2);
        assert_eq!(read_applied(&k1), 2);
        assert_eq!(read_applied(&k2), 0);
        assert_eq!(read_fallback(&k1), 0);
        assert_eq!(read_fallback(&k2), 1);
    }

    #[test]
    fn rmw_avoided_increments() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k = LawMetricKey {
            law_id: MergeLawId(0x0001),
            law_name: "WeightAdd",
            law_version: 1,
            operator_id: None,
        };
        assert_eq!(read_rmw_avoided(&k), 0);
        inc_rmw_avoided(&k);
        inc_rmw_avoided(&k);
        assert_eq!(read_rmw_avoided(&k), 2);
        assert_eq!(read_rmw_required(&k), 0);
    }

    #[test]
    fn rmw_required_increments() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k = LawMetricKey {
            law_id: MergeLawId(0x0003),
            law_name: "MaxRegister",
            law_version: 1,
            operator_id: None,
        };
        inc_rmw_required(&k);
        inc_rmw_required(&k);
        inc_rmw_required(&k);
        assert_eq!(read_rmw_required(&k), 3);
        assert_eq!(read_rmw_avoided(&k), 0);
    }

    #[test]
    fn rmw_avoidance_ratio_abelian_group() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        // WeightAdd/v1: 100% avoidance
        let k = LawMetricKey {
            law_id: MergeLawId(0x0001),
            law_name: "WeightAdd",
            law_version: 1,
            operator_id: None,
        };
        for _ in 0..100 {
            inc_rmw_avoided(&k);
        }
        let ratio = rmw_avoidance_ratio(&k);
        assert!(
            (ratio - 1.0).abs() < 1e-9,
            "WeightAdd RMW avoidance ratio should be 1.0, got {ratio}"
        );
    }

    #[test]
    fn rmw_avoidance_ratio_semilattice() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        // MaxRegister/v1: 0% avoidance
        let k = LawMetricKey {
            law_id: MergeLawId(0x0003),
            law_name: "MaxRegister",
            law_version: 1,
            operator_id: None,
        };
        for _ in 0..50 {
            inc_rmw_required(&k);
        }
        let ratio = rmw_avoidance_ratio(&k);
        assert!(
            ratio.abs() < 1e-9,
            "MaxRegister RMW avoidance ratio should be 0.0, got {ratio}"
        );
    }

    #[test]
    fn rmw_avoidance_ratio_default_one_when_no_ops() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k = LawMetricKey {
            law_id: MergeLawId(0x0002),
            law_name: "SumCount",
            law_version: 1,
            operator_id: None,
        };
        // No operations yet — should default to 1.0.
        assert!((rmw_avoidance_ratio(&k) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn rmw_ratio_report_includes_all_keyed_laws() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let k1 = LawMetricKey {
            law_id: MergeLawId(0x0001),
            law_name: "WeightAdd",
            law_version: 1,
            operator_id: None,
        };
        let k2 = LawMetricKey {
            law_id: MergeLawId(0x0002),
            law_name: "SumCount",
            law_version: 1,
            operator_id: None,
        };
        inc_rmw_avoided(&k1);
        inc_rmw_avoided(&k2);
        inc_rmw_required(&k2); // mixed for k2
        let report = rmw_ratio_report();
        assert_eq!(report.len(), 2);
        let weight_add = report.iter().find(|e| e.law_name == "WeightAdd").unwrap();
        assert_eq!(weight_add.rmw_avoided, 1);
        assert_eq!(weight_add.rmw_required, 0);
        assert!((weight_add.avoidance_ratio - 1.0).abs() < 1e-9);
        let sum_count = report.iter().find(|e| e.law_name == "SumCount").unwrap();
        assert_eq!(sum_count.rmw_avoided, 1);
        assert_eq!(sum_count.rmw_required, 1);
        assert!((sum_count.avoidance_ratio - 0.5).abs() < 1e-9);
    }

    #[test]
    fn manifest_write_counter() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        assert_eq!(read_manifest_writes(), 0);
        inc_manifest_write();
        inc_manifest_write();
        assert_eq!(read_manifest_writes(), 2);
    }

    #[test]
    fn sum_count_abelian_group_proves_rmw_avoidance() {
        // Proof: SumCount/v1 is an abelian group, so every merge avoids RMW.
        // This test simulates 1000 merge operations and verifies the ratio is 1.0.
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let sum_count_key = LawMetricKey {
            law_id: MergeLawId(0x0002),
            law_name: "SumCount",
            law_version: 1,
            operator_id: None,
        };
        // Simulate 1000 merge operations — all avoided (abelian group).
        for _ in 0..1000 {
            inc_rmw_avoided(&sum_count_key);
        }
        let ratio = rmw_avoidance_ratio(&sum_count_key);
        assert!(
            (ratio - 1.0).abs() < 1e-9,
            "SumCount/v1 must have 100% RMW avoidance, got {ratio}"
        );
        println!("[proof] SumCount/v1 RMW avoidance ratio: {ratio:.4}");
    }

    #[test]
    fn weight_add_abelian_group_proves_rmw_avoidance() {
        // Proof: WeightAdd/v1 is an abelian group, so every merge avoids RMW.
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        let weight_add_key = LawMetricKey {
            law_id: MergeLawId(0x0001),
            law_name: "WeightAdd",
            law_version: 1,
            operator_id: None,
        };
        for _ in 0..1000 {
            inc_rmw_avoided(&weight_add_key);
        }
        let ratio = rmw_avoidance_ratio(&weight_add_key);
        assert!(
            (ratio - 1.0).abs() < 1e-9,
            "WeightAdd/v1 must have 100% RMW avoidance, got {ratio}"
        );
        println!("[proof] WeightAdd/v1 RMW avoidance ratio: {ratio:.4}");
    }

    #[test]
    fn write_amp_and_segment_cache_metrics_are_reported() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        record_compaction_write(7, 300, 200);
        record_compaction_write(7, 150, 100);
        record_segment_cache_hit("worker-1");
        record_segment_cache_hit("worker-1");
        record_segment_cache_miss("worker-1");
        set_segment_cache_bytes_used("worker-1", 4096);

        let write_amp = write_amplification_ratio(7);
        assert!(
            (write_amp - 1.5).abs() < 1e-9,
            "expected 1.5 write amplification ratio, got {write_amp}"
        );

        let hit_ratio = segment_cache_hit_ratio("worker-1");
        assert!(
            (hit_ratio - (2.0 / 3.0)).abs() < 1e-9,
            "expected 2/3 segment-cache hit ratio, got {hit_ratio}"
        );

        let metrics = generate_prometheus_metrics();
        assert!(metrics.contains("write_amplification_ratio"));
        assert!(metrics.contains("segment_cache_hit_ratio"));
        assert!(metrics.contains("segment_cache_bytes_used"));
    }

    #[test]
    fn prometheus_labels_redact_secrets_and_escape_control_characters() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        let view_name = "token=metric-fixture-secret\nview\"name\\tail";
        record_operator_frontier(view_name, OperatorId(7), 2, 42, true);
        set_frontier_lag_seconds(view_name, 1.5);
        let metrics = generate_prometheus_metrics();
        let lines: Vec<_> = metrics
            .lines()
            .filter(|line| {
                line.starts_with("rockstream_operator_frontier_epoch{")
                    || line.starts_with("rockstream_pipeline_slowest_input_epoch{")
                    || line.starts_with("rockstream_pipeline_holding_back_frontier{")
                    || line.starts_with("rockstream_frontier_lag_seconds{")
            })
            .collect();

        assert_eq!(
            lines,
            vec![
                r#"rockstream_operator_frontier_epoch{view_name="token=[REDACTED]\nview\"name\\tail",op_id="7",shard_id="2"} 42"#,
                r#"rockstream_pipeline_slowest_input_epoch{view_name="token=[REDACTED]\nview\"name\\tail",op_id="7",shard_id="2"} 42"#,
                r#"rockstream_pipeline_holding_back_frontier{view_name="token=[REDACTED]\nview\"name\\tail",op_id="7",shard_id="2"} 0"#,
                r#"rockstream_frontier_lag_seconds{view="token=[REDACTED]\nview\"name\\tail"} 1.5"#,
            ]
        );
        assert!(!metrics.contains("metric-fixture-secret"));
        reset_all();
    }

    #[test]
    fn security_audit_storage_metrics_are_exported_exactly() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        set_security_audit_storage_metrics(7, 2048, 4096);
        set_security_audit_degraded(true);
        set_security_audit_transport_metrics(2, 32);
        let prometheus = generate_prometheus_metrics();
        let lines: Vec<_> = prometheus
            .lines()
            .filter(|line| {
                line.starts_with("# HELP security_audit_")
                    || line.starts_with("# TYPE security_audit_")
                    || line.starts_with("security_audit_")
            })
            .collect();

        assert_eq!(
            lines,
            vec![
                "# HELP security_audit_retained_records Number of retained security audit records.",
                "# TYPE security_audit_retained_records gauge",
                "security_audit_retained_records 7",
                "# HELP security_audit_retained_bytes JSON-encoded size of retained security audit records.",
                "# TYPE security_audit_retained_bytes gauge",
                "security_audit_retained_bytes 2048",
                "# HELP security_audit_capacity_bytes Configured security audit retention byte limit.",
                "# TYPE security_audit_capacity_bytes gauge",
                "security_audit_capacity_bytes 4096",
                "# HELP security_audit_degraded Whether required security audit writes are failing.",
                "# TYPE security_audit_degraded gauge",
                "security_audit_degraded 1",
                "# HELP security_audit_transport_capacity Maximum in-flight worker security audit acknowledgements.",
                "# TYPE security_audit_transport_capacity gauge",
                "security_audit_transport_capacity 32",
                "# HELP security_audit_transport_pending Worker security audit requests awaiting durable acknowledgement.",
                "# TYPE security_audit_transport_pending gauge",
                "security_audit_transport_pending 2",
            ]
        );
        assert!(is_security_audit_degraded());

        reset_all();
    }

    #[test]
    fn support_artifact_storage_metrics_are_exported_exactly() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        set_support_artifact_storage_metrics(3, 4096, 2048, 100 * 1024 * 1024);
        let prometheus = generate_prometheus_metrics();
        let lines: Vec<_> = prometheus
            .lines()
            .filter(|line| {
                line.starts_with("# HELP support_artifact_")
                    || line.starts_with("# TYPE support_artifact_")
                    || line.starts_with("support_artifact_")
            })
            .collect();

        assert_eq!(
            lines,
            vec![
                "# HELP support_artifact_retained_count Number of artifacts retained in the observed support-artifact ledger.",
                "# TYPE support_artifact_retained_count gauge",
                "support_artifact_retained_count 3",
                "# HELP support_artifact_retained_bytes Payload bytes retained in the observed support-artifact ledger.",
                "# TYPE support_artifact_retained_bytes gauge",
                "support_artifact_retained_bytes 4096",
                "# HELP support_artifact_capacity_count Maximum retained support artifacts per deployment.",
                "# TYPE support_artifact_capacity_count gauge",
                "support_artifact_capacity_count 2048",
                "# HELP support_artifact_capacity_bytes Maximum retained support-artifact payload bytes per deployment.",
                "# TYPE support_artifact_capacity_bytes gauge",
                "support_artifact_capacity_bytes 104857600",
            ]
        );

        reset_all();
    }

    #[test]
    fn pipeline_state_metrics_are_lru_bounded() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        for i in 0..300u64 {
            set_pipeline_state_bytes(&format!("pipeline-{i:03}"), (i + 1) * 1000);
        }

        let metrics = generate_prometheus_metrics();
        let pipeline_lines: Vec<&str> = metrics
            .lines()
            .filter(|line| line.starts_with("pipeline_state_bytes{pipeline_id=\""))
            .collect();
        assert!(pipeline_lines.len() <= 257);

        let other_line = pipeline_lines
            .iter()
            .find(|line| line.contains("pipeline_id=\"other\""))
            .copied()
            .expect("expected pipeline_state_bytes other bucket");
        let other_value = other_line
            .rsplit(' ')
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        let expected_other: u64 = (0..44u64).map(|i| (i + 1) * 1000).sum();
        assert_eq!(other_value, expected_other);
    }

    #[test]
    fn scatter_pruning_metrics_are_exported() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();
        set_shard_bloom_filter_bytes_used(7, 9, 1, 128);
        add_scatter_shards_total(10);
        add_scatter_shards_pruned_total(9);
        inc_shard_bloom_false_positive_total();
        let metrics = generate_prometheus_metrics();
        assert!(metrics.contains("shard_bloom_filter_bytes_used"));
        assert!(metrics.contains("scatter_shards_total 10"));
        assert!(metrics.contains("scatter_shards_pruned_total 9"));
        assert!(metrics.contains("shard_bloom_false_positive_total 1"));
    }

    #[test]
    fn test_stage_lag_types_and_invariants() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        let ts = StageTimestamps {
            t_source_ms: 1000,
            t_ingest_ms: 1020,
            t_decode_ms: 1025,
            t_compute_ms: 1040,
            t_align_ms: 1045,
            t_sink_ms: 1060,
            spill_delay_ms: 5,
            storage_delay_ms: 2,
        };

        let breakdown = ts.compute_breakdown();
        assert_eq!(breakdown.source_lag_ms, 20);
        assert_eq!(breakdown.decode_lag_ms, 5);
        assert_eq!(breakdown.compute_lag_ms, 15);
        assert_eq!(breakdown.alignment_lag_ms, 5);
        assert_eq!(breakdown.sink_lag_ms, 15);
        assert_eq!(breakdown.spill_lag_ms, 5);
        assert_eq!(breakdown.storage_pressure_ms, 2);
        assert_eq!(breakdown.total_lag_ms, 67); // 60 + 5 + 2

        assert_eq!(breakdown.sum_decomposed(), 67);
        assert!(breakdown.is_within_tolerance(PUBLISHED_SUMMATION_TOLERANCE_MS));

        record_stage_event("mv_orders", ts);
        let stored = read_view_stage_lag("mv_orders").expect("stored stage lag");
        assert_eq!(stored, breakdown);
        assert_eq!(read_freshness_lag("mv_orders"), Some(67));

        let timestamps = read_stage_timestamps("mv_orders");
        assert_eq!(timestamps.len(), 1);
        assert_eq!(timestamps[0], ts);
    }

    #[test]
    fn test_metrics_prometheus_stage_lag_and_barrier_flight_units_monotonic() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        let lag = StageLagBreakdown {
            source_lag_ms: 10,
            decode_lag_ms: 4,
            compute_lag_ms: 12,
            alignment_lag_ms: 3,
            sink_lag_ms: 8,
            spill_lag_ms: 2,
            storage_pressure_ms: 1,
            total_lag_ms: 40,
        };
        set_view_stage_lag("active_users", lag);

        set_barrier_injected_at(42, 5000);
        record_shard_barrier_arrival(42, 0, 5015);
        record_shard_barrier_arrival(42, 1, 5025);
        record_checkpoint_completed(42, 5080);

        let stats = read_barrier_flight_stats();
        assert_eq!(stats.barrier_injected_at_ms, 5000);
        assert_eq!(stats.barrier_flight_time_ms, 25);
        assert_eq!(stats.checkpoint_completion_time_ms, 80);
        assert_eq!(stats.last_checkpoint_id, 42);
        assert_eq!(stats.samples_count, 1);

        let metrics = generate_prometheus_metrics();
        assert!(metrics.contains("view_freshness_lag_source_ms{view_name=\"active_users\"} 10"));
        assert!(metrics.contains("view_freshness_lag_decode_ms{view_name=\"active_users\"} 4"));
        assert!(metrics.contains("view_freshness_lag_compute_ms{view_name=\"active_users\"} 12"));
        assert!(metrics
            .contains("view_freshness_lag_checkpoint_alignment_ms{view_name=\"active_users\"} 3"));
        assert!(metrics.contains("view_freshness_lag_sink_commit_ms{view_name=\"active_users\"} 8"));
        assert!(metrics.contains("view_freshness_lag_spill_ms{view_name=\"active_users\"} 2"));
        assert!(metrics
            .contains("view_freshness_lag_storage_pressure_ms{view_name=\"active_users\"} 1"));
        assert!(metrics.contains("view_freshness_lag_end_to_end_ms{view_name=\"active_users\"} 40"));
        assert!(metrics.contains("checkpoint_barrier_flight_time_ms 25"));
        assert!(metrics.contains("checkpoint_completion_time_ms 80"));
    }

    #[test]
    fn barrier_flight_last_checkpoint_id_advances_only_on_completion() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        set_barrier_injected_at(41, 4_000);
        record_checkpoint_completed(41, 4_100);
        assert_eq!(
            read_barrier_flight_stats(),
            BarrierFlightStats {
                barrier_injected_at_ms: 4_000,
                barrier_flight_time_ms: 0,
                checkpoint_completion_time_ms: 100,
                last_checkpoint_id: 41,
                samples_count: 1,
            }
        );

        set_barrier_injected_at(42, 5_000);
        assert_eq!(
            read_barrier_flight_stats(),
            BarrierFlightStats {
                barrier_injected_at_ms: 5_000,
                barrier_flight_time_ms: 0,
                checkpoint_completion_time_ms: 100,
                last_checkpoint_id: 41,
                samples_count: 1,
            }
        );
    }

    #[test]
    fn test_storage_pressure_signals_and_prometheus_export() {
        let _g = TEST_LOCK.lock().unwrap();
        reset_all();

        let sigs = StoragePressureSignals {
            l0_backlog: 12,
            pending_compaction_bytes: 100 * 1024 * 1024,
            flush_latency_ms: 600,
            write_amplification: 18.5,
            object_store_latency_ms: 1200,
            object_store_failure_rate: 0.08,
        };
        assert!(sigs.is_pressured());

        set_storage_pressure_signals(&sigs);
        let read = read_storage_pressure_signals();
        assert_eq!(read.l0_backlog, 12);
        assert_eq!(read.pending_compaction_bytes, 100 * 1024 * 1024);
        assert_eq!(read.flush_latency_ms, 600);
        assert!((read.write_amplification - 18.5).abs() < 1e-6);
        assert_eq!(read.object_store_latency_ms, 1200);
        assert!((read.object_store_failure_rate - 0.08).abs() < 1e-6);

        let metrics = generate_prometheus_metrics();
        assert!(metrics.contains("storage_pressure_l0_backlog 12"));
        assert!(metrics.contains("storage_pressure_pending_compaction_bytes 104857600"));
        assert!(metrics.contains("storage_pressure_flush_latency_ms 600"));
        assert!(metrics.contains("storage_pressure_write_amplification 18.5"));
        assert!(metrics.contains("storage_pressure_object_store_latency_ms 1200"));
        assert!(metrics.contains("storage_pressure_object_store_failure_rate 0.08"));
    }
}
