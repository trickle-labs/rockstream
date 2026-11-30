//! Topology types for the RockStream cluster control plane.
//!
//! These types are used by both the control-plane service and by worker nodes
//! to describe cluster membership, roles, and capacity.

use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::authorization::SecurityAuditRecord;
use crate::compatibility::{
    ProtocolVersion, StorageFormatVersion, SupportedStorageFormatRange, SupportedVersionRange,
};
use crate::frontier::MembershipFrontierReport;
use crate::ids::{ShardId, WorkerId};
use crate::lease::{ShardLease, ShardRevokeReason};

fn legacy_protocol_version() -> ProtocolVersion {
    ProtocolVersion::V1
}

/// The role a node is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    /// Runs all roles in a single process (embedded / development profile).
    All,
    /// Pure worker node: executes operator tasks and owns shards.
    Worker,
    /// Control-plane node: topology catalog, placement, lifecycle.
    Control,
    /// Gateway node: accepts SQL and pgwire connections.
    Gateway,
    /// Frontier coordinator node.
    Frontier,
}

impl std::fmt::Display for NodeRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeRole::All => write!(f, "all"),
            NodeRole::Worker => write!(f, "worker"),
            NodeRole::Control => write!(f, "control"),
            NodeRole::Gateway => write!(f, "gateway"),
            NodeRole::Frontier => write!(f, "frontier"),
        }
    }
}

/// Fraction of physical memory currently available on a worker host, in [0.0, 1.0].
///
/// 1.0 means all physical pages are available; 0.0 means none are available.
/// The placement algorithm prefers workers with higher `capacity_headroom`
/// when assigning shards or operator instances. This is a memory signal, not a
/// measure of CPU utilization.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct CapacityHeadroom(pub f64);

impl CapacityHeadroom {
    /// Fully available (no load).
    pub const FULL: Self = Self(1.0);

    /// Saturated (no headroom).
    pub const EMPTY: Self = Self(0.0);

    /// Create a new `CapacityHeadroom`, clamped to [0.0, 1.0].
    pub fn new(value: f64) -> Self {
        Self(value.clamp(0.0, 1.0))
    }

    /// Returns the raw fraction.
    pub fn fraction(&self) -> f64 {
        self.0
    }
}

impl Default for CapacityHeadroom {
    fn default() -> Self {
        Self::FULL
    }
}

impl std::fmt::Display for CapacityHeadroom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:.2}", self.0)
    }
}

/// Explicit locality metadata advertised by a worker.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerLocation {
    /// Stable host identity shared by all worker processes on the same host.
    #[serde(default)]
    pub host_id: String,
    /// Availability zone / failure domain identifier.
    #[serde(default)]
    pub availability_zone: String,
}

impl WorkerLocation {
    pub fn new(host_id: impl Into<String>, availability_zone: impl Into<String>) -> Self {
        Self {
            host_id: host_id.into(),
            availability_zone: availability_zone.into(),
        }
    }

    pub fn has_same_host_as(&self, other: &Self) -> bool {
        !self.host_id.is_empty() && self.host_id == other.host_id
    }

    pub fn has_same_az_as(&self, other: &Self) -> bool {
        !self.availability_zone.is_empty() && self.availability_zone == other.availability_zone
    }

    pub fn is_unknown(&self) -> bool {
        self.host_id.is_empty() && self.availability_zone.is_empty()
    }
}

/// Explicit exchange/checkpoint capability bits advertised by a worker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerCapabilities {
    /// Supports same-host Arrow shared-memory shuffle transport.
    #[serde(default)]
    pub same_host_arrow_shm_v1: bool,
    /// Supports shuffle payload codec framing.
    #[serde(default)]
    pub shuffle_codec_v1: bool,
    /// Supports compressed checkpoint-manifest codec framing.
    #[serde(default)]
    pub checkpoint_manifest_codec_v1: bool,
    /// Identifies the shared object store used for durable shard data.
    #[serde(default)]
    pub shared_shard_store_id: Option<[u8; 32]>,
}

/// Registration request sent by a worker to the control plane.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerRegistration {
    /// The worker's proposed identity (may be overridden by control plane).
    pub worker_id: WorkerId,
    /// The role this worker is running.
    pub role: NodeRole,
    /// The advertised address for peer connections (`host:port`).
    pub address: String,
    /// Current capacity headroom at the time of registration.
    pub capacity_headroom: CapacityHeadroom,
    /// Worker locality metadata.
    #[serde(default)]
    pub location: WorkerLocation,
    /// Worker feature/capability advertisement.
    #[serde(default)]
    pub capabilities: WorkerCapabilities,
    /// Inclusive gRPC protocol range accepted by this worker.
    #[serde(default)]
    pub protocol_range: SupportedVersionRange,
    /// Inclusive shard storage-format range accepted by this worker.
    #[serde(default)]
    pub storage_format_range: SupportedStorageFormatRange,
    /// Wall-clock timestamp (ms since Unix epoch) when the registration was
    /// sent.
    pub registered_at_ms: u64,
}

impl WorkerRegistration {
    /// Build a registration for a worker joining at `address`.
    pub fn new(
        worker_id: WorkerId,
        role: NodeRole,
        address: impl Into<String>,
        capacity_headroom: CapacityHeadroom,
    ) -> Self {
        let registered_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        Self {
            worker_id,
            role,
            address: address.into(),
            capacity_headroom,
            location: WorkerLocation::default(),
            capabilities: WorkerCapabilities::default(),
            protocol_range: SupportedVersionRange::v4_only(),
            storage_format_range: SupportedStorageFormatRange::default(),
            registered_at_ms,
        }
    }

    pub fn with_location(mut self, location: WorkerLocation) -> Self {
        self.location = location;
        self
    }

    pub fn with_capabilities(mut self, capabilities: WorkerCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub fn with_compatibility(
        mut self,
        protocol_range: SupportedVersionRange,
        storage_format_range: SupportedStorageFormatRange,
    ) -> Self {
        self.protocol_range = protocol_range;
        self.storage_format_range = storage_format_range;
        self
    }
}

/// A snapshot of a worker's state as known to the topology catalog.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WorkerInfo {
    /// Unique identifier assigned / confirmed by the control plane.
    pub worker_id: WorkerId,
    /// Role flags for this node.
    pub role: NodeRole,
    /// Advertised network address (`host:port`).
    pub address: String,
    /// Most recently reported capacity headroom.
    pub capacity_headroom: CapacityHeadroom,
    /// Worker locality metadata.
    #[serde(default)]
    pub location: WorkerLocation,
    /// Worker feature/capability advertisement.
    #[serde(default)]
    pub capabilities: WorkerCapabilities,
    /// Inclusive gRPC protocol range accepted by this worker.
    #[serde(default)]
    pub protocol_range: SupportedVersionRange,
    /// Inclusive shard storage-format range accepted by this worker.
    #[serde(default)]
    pub storage_format_range: SupportedStorageFormatRange,
    /// When this worker registered (ms since Unix epoch).
    pub registered_at_ms: u64,
    /// Whether the worker is currently considered healthy.
    pub healthy: bool,
    /// Current lifecycle state of the worker (v0.38).
    #[serde(default)]
    pub lifecycle: WorkerLifecycleState,
}

impl WorkerInfo {
    /// Construct a `WorkerInfo` from a `WorkerRegistration`.
    pub fn from_registration(reg: &WorkerRegistration) -> Self {
        Self {
            worker_id: reg.worker_id,
            role: reg.role,
            address: reg.address.clone(),
            capacity_headroom: reg.capacity_headroom,
            location: reg.location.clone(),
            capabilities: reg.capabilities,
            protocol_range: reg.protocol_range,
            storage_format_range: reg.storage_format_range,
            registered_at_ms: reg.registered_at_ms,
            healthy: true,
            lifecycle: WorkerLifecycleState::Active,
        }
    }

    /// Update the capacity headroom from a heartbeat.
    pub fn update_capacity(&mut self, headroom: CapacityHeadroom) {
        self.capacity_headroom = headroom;
    }
}

/// Whether every worker can run the requested protocol and storage format.
pub fn assignment_compatible(
    workers: &[WorkerInfo],
    protocol: ProtocolVersion,
    storage_format: StorageFormatVersion,
) -> bool {
    !workers.is_empty()
        && workers.iter().all(|worker| {
            worker.protocol_range.contains(protocol)
                && worker.storage_format_range.contains(storage_format)
        })
}

/// A control-plane message sent from the control service to a worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMessage {
    /// Acknowledgement of successful worker registration.
    Registered {
        /// The canonical worker ID assigned by the control plane.
        worker_id: WorkerId,
        /// Control's protocol level; v1 is assumed for legacy responses.
        #[serde(default = "legacy_protocol_version")]
        protocol_version: ProtocolVersion,
    },
    Deploy {
        descriptor: crate::data_plane::DeploymentDescriptor,
    },
    Execute {
        frame: crate::data_plane::RuntimeExchangeMessage,
    },
    DispatchOwnedShuffle {
        target: WorkerInfo,
        frame: crate::data_plane::RuntimeExchangeMessage,
    },
    PrepareOwnedEpoch {
        intent: crate::data_plane::OwnedEpochIntent,
    },
    FinishOwnedEpoch {
        intent: crate::data_plane::OwnedEpochIntent,
    },
    DeploymentReady {
        workload_id: crate::ids::WorkloadId,
        workers: Vec<crate::data_plane::WorkerExecutionStatus>,
    },
    SourceDeltaCommitted {
        request_id: String,
        epoch: crate::timestamp::Epoch,
    },
    InstallDirectEpochGrant {
        grant: crate::direct_epoch::DirectEpochGrant,
    },
    RevokeDirectEpochGrants {
        metadata: crate::direct_epoch::SourceEpochMetadata,
        grant_id: Option<uuid::Uuid>,
    },
    DirectEpochAuthorized {
        grant: crate::direct_epoch::DirectEpochGrant,
        topology: crate::data_plane::WorkloadTopologySnapshot,
    },
    AdaptiveDiagnostics {
        workload_id: crate::ids::WorkloadId,
        events: Vec<serde_json::Value>,
    },
    WorkloadSnapshot {
        snapshot: crate::data_plane::WorkloadSnapshot,
    },
    ReadWorkload {
        version: u32,
        request_id: String,
        workload_id: crate::ids::WorkloadId,
        shard_ids: Vec<ShardId>,
    },
    ReadOperatorStats {
        request_id: String,
        workload_id: crate::ids::WorkloadId,
        operator_ids: Vec<crate::ids::OperatorId>,
    },
    OperatorStatsSnapshot {
        request_id: String,
        available: bool,
        stats: Vec<crate::explain::IdentifiedOperatorStats>,
    },
    /// The topology has changed; the worker should update its view.
    TopologyChanged {
        /// Current list of healthy workers.
        workers: Vec<WorkerInfo>,
        /// Current shard leases used to authorize shuffle source identities.
        #[serde(default)]
        shard_leases: Vec<ShardLease>,
    },
    /// Acknowledge a worker-reported security audit append.
    SecurityAuditRecorded { request_id: String, persisted: bool },
    /// Instructs the worker to stop gracefully.
    Shutdown,
    /// The control plane has assigned a shard lease to this worker.
    ///
    /// The worker must not write to `lease.shard_id` unless it holds the
    /// current [`LeaseToken`].
    ShardAssigned {
        /// The new lease (includes shard_id, worker_id, lease_token).
        lease: ShardLease,
        /// Set only when assignment is part of a management migration.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_id: Option<String>,
    },
    /// Flush and close one shard before the control plane transfers its lease.
    PrepareShardTransfer {
        operation_id: String,
        lease: ShardLease,
    },
    /// Verify a workload's durable anchor has no unfinished epoch after
    /// control has frozen new admissions for an ownership handoff.
    VerifyWorkloadIdle {
        operation_id: String,
        workload_id: crate::ids::WorkloadId,
        anchor: ShardLease,
    },
    /// Read immutable shared-store ranges into the target cache without opening
    /// a database writer or acquiring the donor's lease.
    WarmShardCache {
        operation_id: String,
        lease: ShardLease,
        /// (isolated cache identity/local path, shared object-store prefix).
        storage_scopes: Vec<(String, String)>,
    },
    /// Create a durable SlateDB checkpoint for an idle shard.
    CreateShardCheckpoint {
        request_id: String,
        checkpoint_id: crate::checkpoint::CheckpointId,
        lease: ShardLease,
    },
    /// The control plane has revoked a previously assigned shard lease.
    ///
    /// The worker must stop writing to `shard_id` immediately and discard
    /// any buffered writes associated with the old token.
    ShardRevoked {
        /// The shard whose lease was revoked.
        shard_id: ShardId,
        /// Why the lease was revoked.
        reason: ShardRevokeReason,
    },
    /// Response to a [`WorkerMessage::FenceWrite`] request: confirms whether
    /// the given [`LeaseToken`] is still the current writer for `shard_id`.
    FenceAck {
        /// The shard that was fenced.
        shard_id: ShardId,
        /// `true` if `lease_token` is the current active token.
        valid: bool,
    },
    /// Instructs the worker to begin the drain protocol (v0.46).
    ///
    /// The worker must transition to `WorkerLifecycleState::Draining`, stop
    /// accepting new shard assignments, and hand off all owned shards within
    /// the specified deadline.
    BeginDrain(DrainRequest),
    /// Operator-visible acknowledgement that a drain request was accepted.
    DrainStatus {
        /// The drained worker.
        worker_id: WorkerId,
        /// Current lifecycle state after applying the request.
        state: WorkerLifecycleState,
        /// Current drain-queue fill level.
        queue_fill: u32,
        /// Configured drain-queue bound.
        queue_capacity: u32,
    },
    /// Generic coded control-plane failure for operator actions.
    OperationFailed {
        /// Registered RS-XXXX code.
        code: String,
        /// Human-readable failure description.
        message: String,
        /// Actionable operator guidance.
        next_steps: String,
    },
    /// Short-lived secret token encrypted for this worker identity.
    SecretTokenIssued { token: crate::secret::SecretToken },
    /// A workload-scoped token refresh failed; revoke the cached token before any further use.
    SecretTokenRejected {
        workload_id: crate::ids::WorkloadId,
        secret_name: String,
        code: String,
        message: String,
        retry: bool,
    },
    /// A secret changed and workers should request a fresh token at an epoch boundary.
    SecretRotated {
        rotation: crate::secret::SecretRotation,
    },
    /// A workload needs a fresh token for one referenced secret.
    SecretRefreshRequired {
        workload_id: crate::ids::WorkloadId,
        secret_name: String,
    },
    /// Published by the control plane after all workers have reported their
    /// pressure samples; consumers (HPA adapters) read this gauge (v0.47).
    ClusterPressureGauge(ClusterWorkerPressure),
    /// Notification that the global cluster frontier has advanced.
    ClusterFrontierAdvanced {
        /// The new cluster frontier epoch.
        epoch: u64,
    },
    /// In-memory observation of a versioned, explicitly configured scope.
    /// Never interpret this as a cluster-wide exchange garbage-collection fence.
    ScopedFrontierObserved {
        scope: String,
        generation: crate::frontier::FrontierGeneration,
        epoch: Option<crate::timestamp::Epoch>,
    },
    /// A shard-lease request (or other leader-gated write) was rejected
    /// because this control node is not currently the Raft-elected
    /// control-plane leader (v0.45.2, M7-S2 leader-only write gating).
    ///
    /// RS-1731: the worker should re-resolve control-plane leadership and
    /// retry against the current leader.
    NotLeader {
        /// The current known leader's node id, if any is known.
        current_leader: Option<u64>,
    },
    /// Response to [`WorkerMessage::ClusterStatusQuery`] (v0.45.2 M7 S4):
    /// this control node's current Raft leadership status, used by
    /// operators/tests to locate the current elected leader without
    /// depending on any specific node already being it (e.g. after a
    /// leader-kill drill's failover).
    ClusterStatusReport {
        /// This node's own Raft node id, or `None` if this node is running
        /// without Raft attached (pre-v0.45.2 single-node control mode).
        node_id: Option<u64>,
        /// This node's current Raft role.
        role: RaftRoleWire,
        /// This node's current Raft term (`0` if Raft is not attached).
        term: u64,
    },
    /// Response to [`WorkerMessage::DiscoverShards`]: active shard object-store
    /// locations and published frontiers for stateless gateways and compactors.
    ServingTopology {
        /// Active shards with their object-store prefix and published frontier.
        shards: Vec<ShardServingInfo>,
        /// Minimum published cluster frontier across active shards, if known.
        #[serde(default)]
        cluster_frontier: Option<u64>,
    },
    /// Response to [`WorkerMessage::GetWorkloadTopology`]: versioned placement
    /// table for direct Arrow IPC routing to shard owners.
    WorkloadTopology {
        snapshot: crate::data_plane::WorkloadTopologySnapshot,
    },
    /// Response to [`WorkerMessage::AcquireConnectorLease`] /
    /// [`WorkerMessage::RenewConnectorLease`]: explicit single-owner connector lease.
    ConnectorLeaseGranted {
        lease: crate::data_plane::ConnectorLease,
    },
    /// Connector lease acquisition or renewal was denied because another
    /// replica owns the connector or the fencing token is stale.
    ConnectorLeaseDenied {
        connector_id: crate::ids::ConnectorId,
        current_owner: Option<String>,
        code: String,
        message: String,
    },
    /// Confirmation that a connector lease was released.
    ConnectorLeaseReleased {
        connector_id: crate::ids::ConnectorId,
        released: bool,
    },
}

/// Metadata describing an active shard's shared object-store location and
/// published frontier for stateless read-serving gateways and compactors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardServingInfo {
    /// Shard identifier.
    pub shard_id: ShardId,
    /// Object-store key prefix for this shard (e.g., `"shards/0"`).
    pub remote_prefix: String,
    /// SlateDB database path inside the shard prefix (e.g., `"db"`).
    pub db_path: String,
    /// Worker currently holding the shard write lease.
    pub worker_id: WorkerId,
    /// Current monotonic lease token for the shard.
    pub lease_token: crate::ids::LeaseToken,
    /// Latest committed frontier epoch reported for this shard, if known.
    #[serde(default)]
    pub published_frontier: Option<u64>,
}

/// Wire-serializable mirror of `rockstream_control::raft::RaftRole`
/// (`rockstream-types` cannot depend on `rockstream-control`, so the
/// leadership status reported over the wire uses this small local copy;
/// `rockstream-control::service` is responsible for the conversion at the
/// boundary).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftRoleWire {
    Follower,
    Candidate,
    Leader,
    /// This control node is not running with Raft attached at all
    /// (pre-v0.45.2 single embedded control node — implicitly the sole
    /// writer, since there is no group to contend leadership with).
    NoRaft,
}

/// Lifecycle state of a worker node (v0.46 drain protocol).
///
/// Transitions: `Active` → `Draining` → `Decommissioned`.
///
/// Once `Decommissioned`, the control plane stops assigning new shards and
/// the worker is removed from the topology after a short grace period.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorkerLifecycleState {
    /// Normal operation — accepts new shard assignments.
    #[default]
    Active,
    /// Drain requested — the worker is handing off all owned shards.
    /// New shard assignments are rejected.  Transitions to `Decommissioned`
    /// once `shards_remaining == 0`.
    Draining {
        /// How many shards are still owned by this worker.
        shards_remaining: u32,
        /// Wall-clock time (ms since Unix epoch) when the drain was requested.
        started_at_ms: u64,
        /// Total bytes across owned shards at drain start.
        #[serde(default)]
        total_bytes: Option<u64>,
        /// Estimated bytes remaining to drain.
        #[serde(default)]
        bytes_remaining: Option<u64>,
        /// Total rows across owned shards at drain start.
        #[serde(default)]
        total_rows: Option<u64>,
        /// Estimated rows remaining to drain.
        #[serde(default)]
        rows_remaining: Option<u64>,
    },
    /// All shards have been migrated away; the worker is idle and may exit.
    Decommissioned {
        /// Wall-clock time (ms since Unix epoch) when decommission completed.
        completed_at_ms: u64,
    },
}

impl WorkerLifecycleState {
    /// Construct a new `Draining` state.
    pub fn draining(shards_remaining: u32, started_at_ms: u64) -> Self {
        Self::Draining {
            shards_remaining,
            started_at_ms,
            total_bytes: None,
            bytes_remaining: None,
            total_rows: None,
            rows_remaining: None,
        }
    }

    /// Returns `true` if the worker is in the `Active` state.
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active)
    }

    /// Returns `true` if the worker is draining or decommissioned
    /// (i.e., should not receive new shard assignments).
    pub fn is_draining_or_decommissioned(&self) -> bool {
        !self.is_active()
    }

    /// Progress phase description.
    pub fn progress_phase(&self) -> String {
        match self {
            Self::Active => "active".to_string(),
            Self::Draining { .. } => "draining".to_string(),
            Self::Decommissioned { .. } => "decommissioned".to_string(),
        }
    }

    /// Number of shards remaining to migrate.
    pub fn shards_remaining(&self) -> Option<u32> {
        match self {
            Self::Active => None,
            Self::Draining {
                shards_remaining, ..
            } => Some(*shards_remaining),
            Self::Decommissioned { .. } => Some(0),
        }
    }

    /// Bytes remaining to drain.
    pub fn bytes_remaining(&self) -> Option<u64> {
        match self {
            Self::Active => None,
            Self::Draining {
                bytes_remaining,
                shards_remaining,
                total_bytes,
                ..
            } => {
                if *shards_remaining == 0 {
                    Some(0)
                } else {
                    bytes_remaining.or(*total_bytes)
                }
            }
            Self::Decommissioned { .. } => Some(0),
        }
    }

    /// Rows remaining to drain.
    pub fn rows_remaining(&self) -> Option<u64> {
        match self {
            Self::Active => None,
            Self::Draining {
                rows_remaining,
                shards_remaining,
                total_rows,
                ..
            } => {
                if *shards_remaining == 0 {
                    Some(0)
                } else {
                    rows_remaining.or(*total_rows)
                }
            }
            Self::Decommissioned { .. } => Some(0),
        }
    }

    /// Bounded estimate of remaining drain time in milliseconds.
    pub fn estimated_remaining_ms(&self) -> Option<u64> {
        match self {
            Self::Active => None,
            Self::Decommissioned { .. } => Some(0),
            Self::Draining {
                shards_remaining,
                started_at_ms,
                total_bytes,
                bytes_remaining,
                ..
            } => {
                if *shards_remaining == 0 {
                    return Some(0);
                }
                let bytes = bytes_remaining
                    .or(*total_bytes)
                    .unwrap_or((*shards_remaining as u64) * 10_000_000);
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let elapsed_ms = now.saturating_sub(*started_at_ms).max(1);
                let total = total_bytes.unwrap_or(bytes);
                let drained = total.saturating_sub(bytes);
                if drained > 0 {
                    let rate = (drained as f64) / (elapsed_ms as f64);
                    if rate > 0.0 {
                        let ms = (bytes as f64 / rate) as u64;
                        return Some(ms.min(600_000));
                    }
                }
                Some(((bytes / (10 * 1024 * 1024)) * 1000).clamp(50, 60_000))
            }
        }
    }

    /// Monotonically advance drain progress.
    pub fn advance_drain_progress(
        &mut self,
        new_shards_remaining: u32,
        new_bytes_remaining: Option<u64>,
        new_rows_remaining: Option<u64>,
    ) {
        if let Self::Draining {
            shards_remaining,
            total_bytes,
            bytes_remaining,
            total_rows,
            rows_remaining,
            ..
        } = self
        {
            if new_shards_remaining == 0 {
                *self = Self::Decommissioned {
                    completed_at_ms: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64,
                };
            } else {
                *shards_remaining = (*shards_remaining).min(new_shards_remaining);
                if let Some(b) = new_bytes_remaining {
                    *bytes_remaining = Some(bytes_remaining.unwrap_or(b).min(b));
                    if total_bytes.is_none() {
                        *total_bytes = Some(b);
                    }
                }
                if let Some(r) = new_rows_remaining {
                    *rows_remaining = Some(rows_remaining.unwrap_or(r).min(r));
                    if total_rows.is_none() {
                        *total_rows = Some(r);
                    }
                }
            }
        }
    }
}

/// Request from the control plane to a worker to begin draining.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrainRequest {
    /// The worker that should begin draining.
    pub worker_id: WorkerId,
    /// Hard deadline by which the drain must complete (ms since Unix epoch).
    /// Workers that exceed this deadline self-fence and stop committing epochs.
    pub deadline_ms: u64,
}

/// Configuration for the proactive splitter (v0.38).
///
/// The proactive splitter monitors per-shard state size and triggers a split
/// *before* the shard reaches the alert threshold, ensuring no freshness SLO
/// is missed due to an emergency reactive split.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProactiveSplitConfig {
    /// Target shard state size in bytes.  Once a shard's state exceeds
    /// `target_shard_state_bytes * split_trigger_fraction` the proactive
    /// splitter schedules a split.
    pub target_shard_state_bytes: u64,
    /// Fraction of `target_shard_state_bytes` at which proactive splitting is
    /// triggered.  Must be in `(0.0, 1.0]`.  Default: `0.80`.
    pub split_trigger_fraction: f64,
    /// Fraction of `target_shard_state_bytes` considered the "alert threshold".
    /// Proactive splits must start before this threshold to meet the SLO.
    /// Default: `0.90`.
    pub alert_threshold_fraction: f64,
}

impl Default for ProactiveSplitConfig {
    fn default() -> Self {
        Self {
            target_shard_state_bytes: 32 * 1024 * 1024 * 1024, // 32 GiB
            split_trigger_fraction: 0.80,
            alert_threshold_fraction: 0.90,
        }
    }
}

impl ProactiveSplitConfig {
    /// Byte threshold at which a proactive split should be scheduled.
    pub fn split_trigger_bytes(&self) -> u64 {
        (self.target_shard_state_bytes as f64 * self.split_trigger_fraction) as u64
    }

    /// Byte threshold considered the "alert threshold".
    pub fn alert_threshold_bytes(&self) -> u64 {
        (self.target_shard_state_bytes as f64 * self.alert_threshold_fraction) as u64
    }
}

/// Per-shard load sample used for skew detection (v0.38).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyLoadSample {
    /// The logical key prefix contributing the load.
    pub key_prefix: Vec<u8>,
    /// CPU consumed by this key in the most recent epoch.
    #[serde(default)]
    pub cpu_nanos: u64,
    /// Bytes processed by this key in the most recent epoch.
    #[serde(default)]
    pub bytes_per_epoch: u64,
    /// State writes attributed to this key in the most recent epoch.
    #[serde(default)]
    pub state_writes_per_epoch: u64,
}

/// Per-shard load sample used for skew detection (v0.47).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardLoadSample {
    /// Which shard this sample describes.
    pub shard_id: ShardId,
    /// Estimated state size in bytes (arrangement rows × avg row size).
    pub state_bytes: u64,
    /// Number of input rows processed in the most recent epoch.
    pub rows_per_epoch: u64,
    /// CPU consumed by the shard in the most recent epoch.
    #[serde(default)]
    pub cpu_nanos: u64,
    /// Bytes processed by the shard in the most recent epoch.
    #[serde(default)]
    pub bytes_per_epoch: u64,
    /// State writes issued by the shard in the most recent epoch.
    #[serde(default)]
    pub state_writes_per_epoch: u64,
    /// Per-key breakdown used to detect hot logical keys.
    #[serde(default)]
    pub key_loads: Vec<KeyLoadSample>,
}

/// Result of a skew-detection pass across all shards (v0.38).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SkewReport {
    /// The shard carrying the heaviest load.
    pub worst_shard: ShardId,
    /// `worst_shard.state_bytes / median_state_bytes`.
    /// A ratio > `skew_threshold` means the cluster is skewed.
    pub load_factor: f64,
    /// Median shard state size in bytes.
    pub median_state_bytes: u64,
    /// Whether the load factor exceeds the configured threshold.
    pub skewed: bool,
}

/// Virtual-bucket configuration for hot-key splitting (v0.38).
///
/// When a single key accumulates disproportionate state (e.g. a viral hashtag
/// in a social-graph view), a virtual bucket sub-divides that key across
/// `bucket_count` logical sub-shards using a stable hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VirtualBucketConfig {
    /// The hot key prefix (first `prefix_len` bytes) that should be split.
    pub key_prefix: Vec<u8>,
    /// How many virtual sub-buckets to create for this prefix.
    /// Must be a power of two in `[2, 1024]`.
    pub bucket_count: u16,
}

/// The `cluster_worker_pressure` metric exposed for infrastructure autoscaling
/// (e.g. Kubernetes HPA) (v0.47).
///
/// Values:
/// - `< 1.0` — cluster has headroom; scale-in safe
/// - `1.0`   — ideal steady state
/// - `> 1.0` — overloaded; add workers
/// - `>= 2.0` — critical; emergency scale-out
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterWorkerPressure {
    /// Pressure value (dimensionless ratio).
    pub pressure: f64,
    /// Pipeline whose demanded/placed ratio currently defines the cluster max.
    pub pipeline_id: String,
    /// Number of shards this pipeline currently demands.
    pub demanded_shard_count: u32,
    /// Number of shards currently placed for this pipeline.
    pub placed_shard_count: u32,
    /// Timestamp when this sample was computed (ms since Unix epoch).
    pub sampled_at_ms: u64,
}

impl ClusterWorkerPressure {
    /// A freshly initialised gauge representing an idle cluster.
    pub fn idle() -> Self {
        Self {
            pressure: 0.0,
            pipeline_id: "idle".to_string(),
            demanded_shard_count: 0,
            placed_shard_count: 1,
            sampled_at_ms: 0,
        }
    }
}

/// A message sent from a worker to the control plane.
pub const DATA_PLANE_DELEGATION_VERSION: u16 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerMessage {
    ReadAdaptiveDiagnostics {
        workload_id: crate::ids::WorkloadId,
    },
    AuthorizeSourceEpoch {
        metadata: crate::direct_epoch::SourceEpochMetadata,
    },
    DirectEpochGrantInstalled {
        worker_id: WorkerId,
        grant_id: uuid::Uuid,
        accepted: bool,
    },
    /// Actor-authorized gateway request over the internal data-plane transport.
    DelegatedDataPlane {
        version: u16,
        actor_assertion: String,
        request: Box<WorkerMessage>,
    },
    /// Initial registration request.
    Register(WorkerRegistration),
    OwnedShuffleReady {
        worker_id: WorkerId,
    },
    OwnedEpochRecoveryRequired {
        worker_id: WorkerId,
        workload_id: crate::ids::WorkloadId,
        shard_id: ShardId,
    },
    OwnedEpochPrepared {
        worker_id: WorkerId,
        intent: crate::data_plane::OwnedEpochIntent,
        error: Option<String>,
    },
    OwnedEpochFinished {
        worker_id: WorkerId,
        intent: crate::data_plane::OwnedEpochIntent,
        error: Option<String>,
    },
    DeployWorkload(crate::data_plane::DeploymentRequest),
    DeploymentReady {
        version: u32,
        workload_id: crate::ids::WorkloadId,
        shard_id: ShardId,
        worker_id: WorkerId,
        process_id: u32,
        operator_ids: Vec<crate::ids::OperatorId>,
        frontier: crate::timestamp::Epoch,
    },
    SubmitSourceDelta(crate::data_plane::SourceDeltaRequest),
    ExecutionProgress {
        output: crate::data_plane::RuntimeOutputDelta,
        input_rows: u64,
        output_rows: u64,
    },
    ExecutionFailed {
        output: crate::data_plane::RuntimeOutputDelta,
        message: String,
    },
    ShuffleDispatchFailed {
        output: crate::data_plane::RuntimeOutputDelta,
        message: String,
    },
    ReadWorkload {
        #[serde(default)]
        version: u32,
        workload_id: crate::ids::WorkloadId,
    },
    WorkloadReadReport {
        version: u32,
        request_id: String,
        workload_id: crate::ids::WorkloadId,
        worker_id: WorkerId,
        available: bool,
        shards: Vec<crate::data_plane::ShardOutput>,
    },
    ReadOperatorStats {
        request_id: String,
        workload_id: crate::ids::WorkloadId,
        operator_ids: Vec<crate::ids::OperatorId>,
    },
    OperatorStatsReport {
        request_id: String,
        workload_id: crate::ids::WorkloadId,
        worker_id: WorkerId,
        stats: Vec<crate::explain::IdentifiedOperatorStats>,
    },
    /// Periodic heartbeat with updated capacity.
    Heartbeat {
        worker_id: WorkerId,
        capacity_headroom: CapacityHeadroom,
    },
    /// Graceful deregistration.
    Deregister {
        worker_id: WorkerId,
    },
    /// Report a security event observed by this authenticated worker.
    ReportSecurityAudit {
        request_id: String,
        record: SecurityAuditRecord,
    },
    /// Request the control plane to acquire a shard lease on behalf of this
    /// worker. The control plane responds with [`ControlMessage::ShardAssigned`]
    /// or an error (connection close).
    RequestShard {
        worker_id: WorkerId,
        shard_id: ShardId,
    },
    /// Ask the control plane whether this token is still the active writer.
    /// Used by a worker before committing an epoch to double-check the fence.
    FenceWrite {
        shard_id: ShardId,
        lease_token: crate::ids::LeaseToken,
    },
    /// Worker acknowledges a drain request and reports how many shards it
    /// still owns (v0.38).
    DrainAck {
        worker_id: WorkerId,
        shards_remaining: u32,
    },
    /// A worker confirms that one migration stage completed.
    ShardTransferAck {
        operation_id: String,
        stage: String,
        worker_id: WorkerId,
        shard_id: ShardId,
        lease_token: crate::ids::LeaseToken,
        success: bool,
        error: Option<String>,
    },
    /// Worker reports the exact durable SlateDB snapshot created for a shard.
    ShardCheckpointAck {
        request_id: String,
        checkpoint_id: crate::checkpoint::CheckpointId,
        worker_id: WorkerId,
        shard_id: ShardId,
        lease_token: crate::ids::LeaseToken,
        shard_checkpoint_id: Option<u64>,
        snapshot_id: Option<String>,
        error: Option<String>,
    },
    /// Worker reports its updated lifecycle state (v0.38).
    LifecycleState {
        worker_id: WorkerId,
        state: WorkerLifecycleState,
    },
    /// Worker reports a per-shard load sample for skew detection (v0.38).
    ShardLoadReport {
        worker_id: WorkerId,
        samples: Vec<ShardLoadSample>,
    },
    /// The current anchor reports a routing epoch only after its all-shard
    /// commit journal has been durably finished. This is metadata, not row data.
    RoutingEpochCommitted {
        worker_id: WorkerId,
        workload_id: crate::ids::WorkloadId,
        anchor_shard_id: ShardId,
        anchor_lease_token: crate::ids::LeaseToken,
        epoch: u64,
        generation: u64,
        request_id: String,
        input_digest: [u8; 32],
        decision: serde_json::Value,
        shard_leases: Vec<(ShardId, crate::ids::LeaseToken)>,
    },
    ShardHeatReport {
        worker_id: WorkerId,
        shard_id: ShardId,
        lease_token: crate::ids::LeaseToken,
        heat: crate::lease::LeaseHeatHint,
    },
    /// Query this control node's current Raft leadership status (v0.45.2
    /// M7 S4). Any connected client (worker, ops tooling, or a test) may
    /// send this at any time without first registering; the control plane
    /// always answers with [`ControlMessage::ClusterStatusReport`].
    ClusterStatusQuery,
    /// Report a shard's current committed frontier epoch to the control
    /// plane's frontier aggregator (v0.45.2 M7 S4 — "frontier publication
    /// resumes within budget" after a control-leadership change). Only the
    /// current Raft leader publishes the resulting cluster frontier; a
    /// non-leader control node still ingests the report (so the meet
    /// computation carries over once it becomes leader) but replies
    /// [`ControlMessage::NotLeader`] instead of
    /// [`ControlMessage::ClusterFrontierAdvanced`].
    ReportShardFrontier {
        shard_id: ShardId,
        epoch: crate::timestamp::Epoch,
    },
    /// Versioned membership-aware frontier report (VS4).
    ReportShardFrontierV2 {
        report: MembershipFrontierReport,
    },
    /// Operator-initiated request to begin draining a worker (v0.46).
    RequestDrain {
        /// The worker that should stop receiving new shard assignments and
        /// migrate away its current shard set.
        worker_id: WorkerId,
    },
    /// Request a short-lived token for a catalog secret.
    ResolveSecretToken {
        secret_name: String,
    },
    /// Request a short-lived token for a secret referenced by one active workload.
    ResolveWorkloadSecretToken {
        workload_id: crate::ids::WorkloadId,
        secret_name: String,
    },
    /// Discover active shards, their shared object-store prefixes, and
    /// published frontiers (used by stateless gateways and dedicated compactors).
    DiscoverShards,
    /// Deploy a workload with an explicit logical shard count decoupled from
    /// the current healthy worker count.
    DeployWorkloadSharded {
        request: crate::data_plane::DeploymentRequest,
        shard_count: usize,
    },
    /// Fetch the cached, versioned shard placement table for a workload so
    /// gateways and connectors can stream Arrow IPC batches directly to shard
    /// owners without routing row payloads through `ControlService`.
    GetWorkloadTopology {
        workload_id: crate::ids::WorkloadId,
    },
    /// Acquire an explicit single-owner lease for a source connector task.
    AcquireConnectorLease {
        connector_id: crate::ids::ConnectorId,
        owner_id: String,
        ttl_ms: u64,
    },
    /// Renew an active single-owner connector lease.
    RenewConnectorLease {
        connector_id: crate::ids::ConnectorId,
        owner_id: String,
        lease_token: crate::ids::LeaseToken,
        ttl_ms: u64,
    },
    /// Release a held single-owner connector lease.
    ReleaseConnectorLease {
        connector_id: crate::ids::ConnectorId,
        owner_id: String,
        lease_token: crate::ids::LeaseToken,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::WorkerId;

    #[test]
    fn capacity_headroom_clamps() {
        assert_eq!(CapacityHeadroom::new(1.5).0, 1.0);
        assert_eq!(CapacityHeadroom::new(-0.1).0, 0.0);
        assert_eq!(CapacityHeadroom::new(0.75).0, 0.75);
    }

    #[test]
    fn worker_registration_roundtrip_preserves_location_and_capabilities() {
        let reg = WorkerRegistration::new(
            WorkerId(1),
            NodeRole::Worker,
            "127.0.0.1:7001",
            CapacityHeadroom::new(0.8),
        )
        .with_location(WorkerLocation::new("host-a", "az-1"))
        .with_capabilities(WorkerCapabilities {
            same_host_arrow_shm_v1: true,
            shuffle_codec_v1: true,
            checkpoint_manifest_codec_v1: true,
            shared_shard_store_id: None,
        });
        let json = serde_json::to_string(&reg).unwrap();
        let decoded: WorkerRegistration = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.worker_id, WorkerId(1));
        assert_eq!(decoded.address, "127.0.0.1:7001");
        assert_eq!(decoded.location.host_id, "host-a");
        assert_eq!(decoded.location.availability_zone, "az-1");
        assert!(decoded.capabilities.same_host_arrow_shm_v1);
        assert!(decoded.capabilities.shuffle_codec_v1);
        assert!(decoded.capabilities.checkpoint_manifest_codec_v1);
    }

    #[test]
    fn legacy_worker_registration_defaults_location_and_capabilities() {
        let legacy = serde_json::json!({
            "worker_id": 7,
            "role": "worker",
            "address": "127.0.0.1:7007",
            "capacity_headroom": 1.0,
            "registered_at_ms": 1234
        });
        let decoded: WorkerRegistration = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded.location, WorkerLocation::default());
        assert_eq!(decoded.capabilities, WorkerCapabilities::default());
    }

    #[test]
    fn worker_message_register_roundtrip() {
        let reg = WorkerRegistration::new(
            WorkerId(2),
            NodeRole::Worker,
            "127.0.0.1:7002",
            CapacityHeadroom::FULL,
        );
        let msg = WorkerMessage::Register(reg);
        let json = serde_json::to_string(&msg).unwrap();
        let decoded: WorkerMessage = serde_json::from_str(&json).unwrap();
        match decoded {
            WorkerMessage::Register(r) => assert_eq!(r.worker_id, WorkerId(2)),
            _ => panic!("unexpected message variant"),
        }
    }

    #[test]
    fn control_message_registered_roundtrip() {
        let msg = ControlMessage::Registered {
            worker_id: WorkerId(3),
            protocol_version: ProtocolVersion::V4,
        };
        let json = serde_json::to_string(&msg).unwrap();
        let decoded: ControlMessage = serde_json::from_str(&json).unwrap();
        match decoded {
            ControlMessage::Registered {
                worker_id,
                protocol_version,
            } => {
                assert_eq!(worker_id, WorkerId(3));
                assert_eq!(protocol_version, ProtocolVersion::V4);
            }
            _ => panic!("unexpected message variant"),
        }
    }

    #[test]
    fn legacy_registration_ack_defaults_to_v1() {
        let legacy = serde_json::json!({ "type": "registered", "worker_id": 3 });
        let decoded: ControlMessage = serde_json::from_value(legacy).unwrap();
        assert!(matches!(
            decoded,
            ControlMessage::Registered {
                protocol_version: ProtocolVersion::V1,
                ..
            }
        ));
    }

    #[test]
    fn node_role_display() {
        assert_eq!(NodeRole::Control.to_string(), "control");
        assert_eq!(NodeRole::Worker.to_string(), "worker");
        assert_eq!(NodeRole::All.to_string(), "all");
    }

    #[test]
    fn worker_info_from_registration() {
        let reg = WorkerRegistration::new(
            WorkerId(5),
            NodeRole::Worker,
            "10.0.0.1:7005",
            CapacityHeadroom::new(0.6),
        )
        .with_location(WorkerLocation::new("host-z", "az-9"))
        .with_capabilities(WorkerCapabilities {
            same_host_arrow_shm_v1: true,
            shuffle_codec_v1: false,
            checkpoint_manifest_codec_v1: true,
            shared_shard_store_id: None,
        });
        let info = WorkerInfo::from_registration(&reg);
        assert_eq!(info.worker_id, WorkerId(5));
        assert!(info.healthy);
        assert_eq!(info.capacity_headroom.fraction(), 0.6);
        assert_eq!(info.location.host_id, "host-z");
        assert_eq!(info.location.availability_zone, "az-9");
        assert!(info.capabilities.same_host_arrow_shm_v1);
        assert!(!info.capabilities.shuffle_codec_v1);
        assert!(info.capabilities.checkpoint_manifest_codec_v1);
    }
}
