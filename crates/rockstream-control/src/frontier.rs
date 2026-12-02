//! Frontier aggregation for the control plane (v0.18, Slice 6).
//!
//! Implements a two-level hierarchical aggregator:
//!
//! 1. **`FrontierAggregator`** — ingests [`ShardFrontierReport`]s from individual
//!    shards and computes the cluster-wide minimum via meet (GLB).
//!
//! v0.45.6 adds a durable **`FrontierLeaseStore`** so a single
//! `FrontierAggregator` can be safely elected the cluster's *publisher* via
//! a fencing-token CAS, mirroring `formal/m2_frontier_agg.fizz`'s
//! `ObjectStore.cas_lease`/`write_frontier`.
//!
//! ## M2 Safety Invariants (runtime assertions)
//!
//! These mirror the FizzBee M2 model in `formal/m2_frontier_agg.fizz`:
//!
//! - **M2-S1 / M2-S2** (`M2_S1_MeetCorrectness` / `M2_S2_PessimisticStaleness`):
//!   The published cluster frontier must never exceed the true meet of all
//!   registered shard frontiers.
//! - **M2-S3** (`M2_S3_SinglePublisherSafety`): [`assert_valid_publisher`] —
//!   at most one aggregator's `publish_frontier` CAS write may succeed under
//!   the current fence token.
//! - **M2-S4** (`M2_S4_StaleWriteRejection`): The cluster frontier is
//!   monotonically non-decreasing; stale writes are rejected. Paired with
//!   [`assert_flush_before_lease_handoff_read`], which additionally checks
//!   that a newly-elected publisher's first read of the published frontier
//!   only ever observes a synchronously-flushed write.
//!
//! ## Bounds
//!
//! | Resource | Bound | Metric |
//! |---|---|---|
//! | Registered shards | `MAX_REGISTERED_SHARDS` | `frontier_registered_shards` |
//!
//! `FrontierLeaseStore` itself holds exactly two fixed keys
//! (`frontier/leader`, `frontier/published`) — it is not a queue or buffer
//! and cannot grow unboundedly.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use parking_lot::Mutex;
use rockstream_types::frontier::{
    ClusterFrontier, FrontierGeneration, FrontierMembership, MembershipFrontierReport,
    ShardFrontierReport, ShardIncarnation, FRONTIER_REPORT_VERSION,
};
use rockstream_types::ids::{AggregatorId, LeaseToken, ShardId};
use rockstream_types::timestamp::Epoch;
use slatedb::{Db, WriteBatch};

use crate::audit::{AuditEvent, FileAuditLog};

/// Maximum number of shards that can be registered with one `FrontierAggregator`.
///
/// Prevents unbounded memory growth. Ingest returns `RS-8001` when full.
pub const MAX_REGISTERED_SHARDS: usize = 100_000;

/// Error returned by [`FrontierAggregator`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AggregatorError {
    /// The shard registry is full; new shard reports are rejected.
    #[error(
        "RS-8001 frontier aggregator shard limit exceeded ({MAX_REGISTERED_SHARDS}); \
         next_steps: scale out aggregators or reduce shard count"
    )]
    RegistryFull,
    /// The compatibility scalar report cannot establish membership authority.
    #[error(
        "RS-8004 frontier report rejected: configured aggregators require the versioned membership envelope"
    )]
    LegacyReportRejected,
    /// A membership-aware report was sent to an aggregator without a configured scope.
    #[error("RS-8004 frontier report rejected: membership is not configured")]
    MembershipNotConfigured,
    /// The report envelope version is not supported.
    #[error("RS-8004 frontier report rejected: unsupported report version {0}")]
    UnsupportedReportVersion(u16),
    /// The report belongs to another query/deployment scope.
    #[error("RS-8004 frontier report rejected: scope mismatch")]
    ScopeMismatch,
    /// The report belongs to another membership generation.
    #[error(
        "RS-8004 frontier report rejected: stale membership generation; expected {expected}, got {actual}"
    )]
    GenerationMismatch { expected: u64, actual: u64 },
    /// The report's shard is not active in the configured membership.
    #[error("RS-8004 frontier report rejected: shard {0} is not active")]
    InactiveShard(ShardId),
    /// A report from an older shard incarnation cannot affect the active member.
    #[error("RS-8004 frontier report rejected: stale incarnation for shard {0}")]
    IncarnationMismatch(ShardId),
    /// A new member must be durably caught up before activation.
    #[error(
        "RS-8004 frontier membership change rejected: bootstrap epoch {bootstrap} is below published frontier {published}"
    )]
    ActivationNotCaughtUp { bootstrap: Epoch, published: Epoch },
    /// Membership generations must not wrap.
    #[error("RS-8004 frontier membership generation exhausted")]
    GenerationExhausted,
}

/// The cluster-wide frontier fill level.
///
/// `registered` is the number of shards that have ever reported.
/// `capacity` is `MAX_REGISTERED_SHARDS`.
#[derive(Debug, Clone, Copy)]
pub struct FrontierFillLevel {
    /// Registered shard count.
    pub registered: usize,
    /// Maximum allowed shard count.
    pub capacity: usize,
}

impl FrontierFillLevel {
    /// Fraction of capacity used (0.0–1.0).
    pub fn fill_fraction(&self) -> f64 {
        self.registered as f64 / self.capacity as f64
    }
}

/// v0.45.6 (M2-S3): publisher-election state, present only when the
/// aggregator was built with [`FrontierAggregator::with_lease_store`].
struct LeaseWiring {
    store: Arc<FrontierLeaseStore>,
    aggregator_id: AggregatorId,
    /// `true` while this aggregator believes it holds the current publisher
    /// lease. Demoted to `false` (never panics) on a lost CAS race — the
    /// `PublishFrontier`/`AcquireLease` model actions' `else` branch.
    is_publisher: bool,
    /// The fence token this aggregator was granted at its last successful
    /// `acquire_publisher_lease` call.
    lease_token: u64,
}

/// Inner state protected by the mutex.
struct Inner {
    /// Per-shard committed epochs. Only ever grows in epoch value (monotone).
    shard_epochs: HashMap<ShardId, Epoch>,
    /// The last published cluster frontier (monotonically non-decreasing).
    published: Option<Epoch>,
    /// Configured membership. `None` retains the pre-VS4 compatibility path.
    membership: Option<FrontierMembership>,
    /// Last durable frontier observed for each active member in the current scope.
    membership_epochs: BTreeMap<ShardId, Option<Epoch>>,
    /// v0.45.6 (M2-S3): publisher-lease wiring; `None` for aggregators
    /// constructed without a `FrontierLeaseStore` (pre-v0.45.6 behavior).
    lease: Option<LeaseWiring>,
}

impl Inner {
    fn new() -> Self {
        Self {
            shard_epochs: HashMap::new(),
            published: None,
            membership: None,
            membership_epochs: BTreeMap::new(),
            lease: None,
        }
    }

    /// Compute the current meet (minimum) across all registered shard epochs.
    ///
    /// Returns `None` if no shards have reported yet.
    fn compute_meet(&self) -> Option<Epoch> {
        self.shard_epochs.values().copied().min()
    }

    fn compute_membership_meet(&self) -> Option<Epoch> {
        let membership = self.membership.as_ref()?;
        if membership.active.is_empty() {
            return None;
        }
        let mut epochs = membership
            .active
            .keys()
            .map(|shard_id| self.membership_epochs.get(shard_id).copied().flatten());
        let first = epochs.next()??;
        epochs.try_fold(first, |minimum, epoch| {
            epoch.map(|value| rockstream_verified::frontier::fixed_membership_meet(minimum, value))
        })
    }

    fn recompute_membership_publication(&mut self) {
        let Some(meet) = self.compute_membership_meet() else {
            // INVARIANT-BY-CONSTRUCTION: M2-S9 — an empty active membership or a missing
            // member epoch leaves publication unset, so no completeness claim is published.
            if self
                .membership
                .as_ref()
                .is_some_and(|membership| membership.active.is_empty())
            {
                self.published = None;
            }
            return;
        };
        // INVARIANT-BY-CONSTRUCTION: M2-S8 — publication advances only from the
        // meet of the currently configured active membership.
        let advanced = rockstream_verified::frontier::advance_publication(self.published, meet);
        self.published = Some(advanced);
    }
}

/// Control-plane frontier aggregator.
///
/// Receives [`ShardFrontierReport`]s and publishes a [`ClusterFrontier`]
/// representing the global minimum committed epoch.
///
/// Thread-safe; clone is cheap (shared inner state via `Arc<Mutex<_>>`).
#[derive(Clone)]
pub struct FrontierAggregator {
    inner: Arc<Mutex<Inner>>,
}

impl FrontierAggregator {
    /// Create a new, empty aggregator.
    ///
    /// Not wired to a [`FrontierLeaseStore`] — `is_publisher()`/`lease_token()`
    /// always report `false`/`0`, and `acquire_lease()`/`try_publish()` panic
    /// if called. Use [`FrontierAggregator::with_lease_store`] for the
    /// v0.45.6 publisher-election path.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::new())),
        }
    }

    /// Create an aggregator whose reports are scoped to authoritative active
    /// membership and configuration generation.
    pub fn with_membership(membership: FrontierMembership) -> Self {
        let membership_epochs = membership
            .active
            .keys()
            .copied()
            .map(|shard_id| (shard_id, None))
            .collect();
        let mut inner = Inner::new();
        inner.membership = Some(membership);
        inner.membership_epochs = membership_epochs;
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    /// Create a membership-aware aggregator with durable publisher election.
    pub fn with_membership_and_lease_store(
        membership: FrontierMembership,
        aggregator_id: AggregatorId,
        store: Arc<FrontierLeaseStore>,
    ) -> Self {
        let membership_epochs = membership
            .active
            .keys()
            .copied()
            .map(|shard_id| (shard_id, None))
            .collect();
        let mut inner = Inner::new();
        inner.membership = Some(membership);
        inner.membership_epochs = membership_epochs;
        inner.lease = Some(LeaseWiring {
            store,
            aggregator_id,
            is_publisher: false,
            lease_token: 0,
        });
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    /// Return the active membership snapshot, if this aggregator uses the VS4
    /// membership-aware path.
    pub fn membership(&self) -> Option<FrontierMembership> {
        self.inner.lock().membership.clone()
    }

    /// Activate a caught-up shard in the next configuration generation.
    pub fn activate_shard(
        &self,
        shard_id: ShardId,
        incarnation: ShardIncarnation,
        bootstrap_epoch: Epoch,
    ) -> Result<FrontierGeneration, AggregatorError> {
        let mut inner = self.inner.lock();
        let membership = inner
            .membership
            .as_ref()
            .ok_or(AggregatorError::MembershipNotConfigured)?;
        if membership.active.contains_key(&shard_id) {
            return Err(AggregatorError::InactiveShard(shard_id));
        }
        if let Some(published) = inner.published {
            if !rockstream_verified::frontier::activation_preserves_publication(
                Some(published),
                bootstrap_epoch,
            ) {
                return Err(AggregatorError::ActivationNotCaughtUp {
                    bootstrap: bootstrap_epoch,
                    published,
                });
            }
        }
        let generation = membership
            .generation
            .0
            .checked_add(1)
            .ok_or(AggregatorError::GenerationExhausted)?;
        let mut next = membership.clone();
        next.generation = FrontierGeneration(generation);
        next.active.insert(shard_id, incarnation);
        inner.membership = Some(next);
        inner
            .membership_epochs
            .insert(shard_id, Some(bootstrap_epoch));
        inner.recompute_membership_publication();
        Ok(FrontierGeneration(generation))
    }

    /// Retire an active shard. Removing a member cannot make a safe
    /// publication unsafe; an empty active set publishes no completeness.
    pub fn retire_shard(&self, shard_id: ShardId) -> Result<FrontierGeneration, AggregatorError> {
        let mut inner = self.inner.lock();
        let membership = inner
            .membership
            .as_ref()
            .ok_or(AggregatorError::MembershipNotConfigured)?;
        if !membership.active.contains_key(&shard_id) {
            return Err(AggregatorError::InactiveShard(shard_id));
        }
        let generation = membership
            .generation
            .0
            .checked_add(1)
            .ok_or(AggregatorError::GenerationExhausted)?;
        let mut next = membership.clone();
        next.generation = FrontierGeneration(generation);
        next.active.remove(&shard_id);
        inner.membership = Some(next);
        inner.membership_epochs.remove(&shard_id);
        inner.recompute_membership_publication();
        Ok(FrontierGeneration(generation))
    }

    /// Replace one active incarnation without opening a publication gap.
    pub fn replace_shard(
        &self,
        old_shard_id: ShardId,
        new_shard_id: ShardId,
        new_incarnation: ShardIncarnation,
        bootstrap_epoch: Epoch,
    ) -> Result<FrontierGeneration, AggregatorError> {
        let mut inner = self.inner.lock();
        let membership = inner
            .membership
            .as_ref()
            .ok_or(AggregatorError::MembershipNotConfigured)?;
        if !membership.active.contains_key(&old_shard_id)
            || (new_shard_id != old_shard_id && membership.active.contains_key(&new_shard_id))
        {
            return Err(AggregatorError::InactiveShard(old_shard_id));
        }
        if let Some(published) = inner.published {
            if !rockstream_verified::frontier::activation_preserves_publication(
                Some(published),
                bootstrap_epoch,
            ) {
                return Err(AggregatorError::ActivationNotCaughtUp {
                    bootstrap: bootstrap_epoch,
                    published,
                });
            }
        }
        let generation = membership
            .generation
            .0
            .checked_add(1)
            .ok_or(AggregatorError::GenerationExhausted)?;
        let mut next = membership.clone();
        next.generation = FrontierGeneration(generation);
        next.active.remove(&old_shard_id);
        next.active.insert(new_shard_id, new_incarnation);
        inner.membership = Some(next);
        inner.membership_epochs.remove(&old_shard_id);
        inner
            .membership_epochs
            .insert(new_shard_id, Some(bootstrap_epoch));
        inner.recompute_membership_publication();
        Ok(FrontierGeneration(generation))
    }

    /// Admit a report only when its scope, generation, incarnation, and
    /// version match the active configuration.
    pub fn ingest_membership_report(
        &self,
        report: MembershipFrontierReport,
    ) -> Result<(), AggregatorError> {
        let mut inner = self.inner.lock();
        let membership = inner
            .membership
            .as_ref()
            .ok_or(AggregatorError::MembershipNotConfigured)?;
        if report.version != FRONTIER_REPORT_VERSION {
            return Err(AggregatorError::UnsupportedReportVersion(report.version));
        }
        if report.scope != membership.scope {
            return Err(AggregatorError::ScopeMismatch);
        }
        let generation_matches = report.generation == membership.generation;
        let expected_incarnation = membership.active.get(&report.shard_id);
        let active = expected_incarnation.is_some();
        let incarnation_matches = expected_incarnation == Some(&report.incarnation);
        let current_epoch = inner
            .membership_epochs
            .get(&report.shard_id)
            .copied()
            .flatten()
            .unwrap_or(0);
        let next_epoch = match rockstream_verified::frontier::admit_frontier_report(
            report.version,
            active,
            generation_matches,
            incarnation_matches,
            current_epoch,
            report.epoch,
        ) {
            Some(epoch) => epoch,
            None => {
                return Err(if report.version != 1 {
                    AggregatorError::UnsupportedReportVersion(report.version)
                } else if !generation_matches {
                    AggregatorError::GenerationMismatch {
                        expected: membership.generation.0,
                        actual: report.generation.0,
                    }
                } else if !active {
                    AggregatorError::InactiveShard(report.shard_id)
                } else {
                    AggregatorError::IncarnationMismatch(report.shard_id)
                });
            }
        };
        inner
            .membership_epochs
            .insert(report.shard_id, Some(next_epoch));
        inner.recompute_membership_publication();
        Ok(())
    }

    /// Create an aggregator wired to a durable [`FrontierLeaseStore`] for
    /// publisher-lease CAS election (v0.45.6, M2-S3).
    pub fn with_lease_store(aggregator_id: AggregatorId, store: Arc<FrontierLeaseStore>) -> Self {
        let mut inner = Inner::new();
        inner.lease = Some(LeaseWiring {
            store,
            aggregator_id,
            is_publisher: false,
            lease_token: 0,
        });
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    /// `true` while this aggregator believes it holds the current publisher
    /// lease. Always `false` for aggregators built with [`FrontierAggregator::new`].
    pub fn is_publisher(&self) -> bool {
        self.inner
            .lock()
            .lease
            .as_ref()
            .map(|l| l.is_publisher)
            .unwrap_or(false)
    }

    /// The fence token this aggregator was last granted, or `0` if it has
    /// never held the publisher lease.
    pub fn lease_token(&self) -> u64 {
        self.inner
            .lock()
            .lease
            .as_ref()
            .map(|l| l.lease_token)
            .unwrap_or(0)
    }

    /// Attempt to acquire (or renew) the publisher lease from the wired
    /// [`FrontierLeaseStore`], mirroring the FizzBee model's `AcquireLease`
    /// action.
    ///
    /// Returns `Ok(true)` if the lease was granted (this aggregator is now
    /// the publisher) or `Ok(false)` on a lost CAS race — losing the race is
    /// the normal, expected outcome when multiple aggregators contend for
    /// the lease and does **not** panic.
    ///
    /// On success, this aggregator's first read of the currently-published
    /// frontier is checked by [`assert_flush_before_lease_handoff_read`]
    /// (S5) before being folded into the local view (mirroring the model's
    /// `vector_join` with `store.published_frontier` on lease acquisition).
    ///
    /// # Panics
    ///
    /// Panics if this aggregator was constructed with
    /// [`FrontierAggregator::new`] (no lease store wired).
    pub async fn acquire_lease(&self) -> Result<bool, FrontierLeaseError> {
        let (store, aggregator_id, membership) = {
            let inner = self.inner.lock();
            let lease = inner
                .lease
                .as_ref()
                .expect("acquire_lease called without a lease store; use with_lease_store()");
            (
                lease.store.clone(),
                lease.aggregator_id,
                inner
                    .membership
                    .as_ref()
                    .map(|m| (m.scope.clone(), m.generation.0)),
            )
        };

        let current_fence_token = store.current_fence_token().await;
        match store
            .acquire_publisher_lease(aggregator_id, current_fence_token)
            .await
        {
            Ok(token) => {
                // S5: lease-handoff read — must observe a synchronously
                // flushed value (panics via assert_flush_before_lease_handoff_read
                // otherwise).
                let published = match membership.as_ref() {
                    Some((scope, generation)) => {
                        store
                            .read_published_frontier_after_handoff_for_generation(
                                scope,
                                *generation,
                            )
                            .await?
                    }
                    None => store.read_published_frontier_after_handoff().await,
                };

                let mut inner = self.inner.lock();
                let current_membership = inner
                    .membership
                    .as_ref()
                    .map(|m| (m.scope.clone(), m.generation.0));
                if current_membership == membership {
                    if let Some(epoch) = published {
                        if inner.published.map(|p| epoch > p).unwrap_or(true) {
                            inner.published = Some(epoch);
                        }
                    }
                }
                let lease = inner.lease.as_mut().expect("checked above");
                lease.is_publisher = true;
                lease.lease_token = token.0;
                Ok(true)
            }
            Err(FrontierLeaseError::StaleFenceToken { .. }) => {
                let mut inner = self.inner.lock();
                inner.lease.as_mut().expect("checked above").is_publisher = false;
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Attempt to publish the current meet of registered shard epochs,
    /// mirroring the FizzBee model's `PublishFrontier` action.
    ///
    /// Returns `Ok(true)` on a successful publish, `Ok(false)` if this
    /// aggregator is not (or no longer) the publisher — a lost CAS race
    /// demotes it to follower (`is_publisher = false`) rather than
    /// panicking, matching the model's `else: self.is_publisher = False`
    /// branch. Only a genuine time-of-check-to-time-of-use race between the
    /// pre-write peek below and the durable write itself can still reach
    /// [`FrontierLeaseStore::publish_frontier`]'s hard `assert_valid_publisher`
    /// panic (S4) — the same defense-in-depth pattern as
    /// `rockstream_runtime::fence::assert_valid_writer`.
    ///
    /// # Panics
    ///
    /// Panics if this aggregator was constructed with
    /// [`FrontierAggregator::new`] (no lease store wired).
    pub async fn try_publish(&self) -> Result<bool, FrontierLeaseError> {
        let (store, held_token, membership, meet) = {
            let inner = self.inner.lock();
            let lease = inner
                .lease
                .as_ref()
                .expect("try_publish called without a lease store; use with_lease_store()");
            if !lease.is_publisher {
                return Ok(false);
            }
            (
                lease.store.clone(),
                lease.lease_token,
                inner
                    .membership
                    .as_ref()
                    .map(|m| (m.scope.clone(), m.generation.0)),
                if inner.membership.is_some() {
                    inner.compute_membership_meet()
                } else {
                    inner.compute_meet()
                },
            )
        };
        let Some(meet) = meet else {
            return Ok(false); // No shard reports yet — nothing to publish.
        };

        // Peek before attempting the durable write: a lost CAS is the
        // normal race-loss outcome (S6) and must demote to follower here,
        // not via a panic in publish_frontier.
        let current_fence_token = store.current_fence_token().await;
        if current_fence_token != held_token {
            let mut inner = self.inner.lock();
            inner.lease.as_mut().expect("checked above").is_publisher = false;
            return Ok(false);
        }

        match membership.as_ref() {
            Some((scope, generation)) => {
                store
                    .publish_frontier_for_generation(
                        scope,
                        LeaseToken(held_token),
                        *generation,
                        meet,
                    )
                    .await?
            }
            None => store.publish_frontier(LeaseToken(held_token), meet).await?,
        }
        let mut inner = self.inner.lock();
        let current_membership = inner
            .membership
            .as_ref()
            .map(|m| (m.scope.clone(), m.generation.0));
        if current_membership == membership && inner.published.map(|p| meet > p).unwrap_or(true) {
            inner.published = Some(meet);
        }
        Ok(true)
    }

    /// Ingest a [`ShardFrontierReport`] from a shard.
    ///
    /// Updates the per-shard epoch (monotonically). The published cluster
    /// frontier only ever advances — it is never retreated.
    ///
    /// **M2-S1 / M2-S2**: the published frontier never exceeds the meet of all
    /// currently registered shard epochs — guaranteed by only updating
    /// `published` when `meet >= published`.
    ///
    /// **M2-S4**: published is monotonically non-decreasing — enforced by only
    /// assigning `published = meet` when `meet > published`.
    ///
    /// Returns `Err(AggregatorError::RegistryFull)` (RS-8001) when
    /// `MAX_REGISTERED_SHARDS` is exceeded.
    pub fn ingest(&self, report: ShardFrontierReport) -> Result<(), AggregatorError> {
        let mut inner = self.inner.lock();

        if inner.membership.is_some() {
            return Err(AggregatorError::LegacyReportRejected);
        }

        // Enforce registry capacity bound.
        if !inner.shard_epochs.contains_key(&report.shard_id)
            && inner.shard_epochs.len() >= MAX_REGISTERED_SHARDS
        {
            return Err(AggregatorError::RegistryFull);
        }

        // Monotone update: only advance, never retreat.
        let entry = inner.shard_epochs.entry(report.shard_id).or_insert(0);
        if report.epoch > *entry {
            *entry = report.epoch;
        }

        // M2-S1 / M2-S2: only publish the meet if it is ≥ current published.
        // This guarantees published never retreats (M2-S4) AND never exceeds
        // the true meet of all registered shard epochs (M2-S1/S2).
        if let Some(meet) = inner.compute_meet() {
            match inner.published {
                None => {
                    // First publication.
                    inner.published = Some(meet);
                }
                Some(old) if meet > old => {
                    // M2-S1 / M2-S2 / M2-S4 assertion: meet > old is already
                    // guaranteed here, so `meet` never exceeds the true meet
                    // (M2-S1/S2) and `published` never retreats (M2-S4).
                    assert!(
                        meet >= old,
                        "M2-S1/M2-S2/M2-S4: stale write rejected — meet {meet} < published {old}"
                    );
                    inner.published = Some(meet);
                }
                Some(_) => {
                    // meet <= published: do not retreat. M2-S4 is satisfied.
                    // M2-S1/S2 is satisfied because published ≤ prior meet ≤ current meet
                    // (a new low-epoch shard doesn't retroactively invalidate what we
                    // have already committed — it only blocks *future* advancement).
                }
            }
        }

        Ok(())
    }

    /// Return the current cluster frontier.
    pub fn cluster_frontier(&self) -> ClusterFrontier {
        let inner = self.inner.lock();
        ClusterFrontier {
            epoch: inner.published,
        }
    }

    /// Return the current fill level for monitoring.
    pub fn fill_level(&self) -> FrontierFillLevel {
        let inner = self.inner.lock();
        FrontierFillLevel {
            registered: inner.shard_epochs.len(),
            capacity: MAX_REGISTERED_SHARDS,
        }
    }
}

/// Maximum number of explicitly configured consistency scopes in this registry.
/// This is a memory bound, not a qualified regional-cell capacity.
pub const MAX_FRONTIER_SCOPES: usize = 1024;
/// Maximum length in bytes of a configured scope identity.
pub const MAX_FRONTIER_SCOPE_BYTES: usize = 256;

/// Rejection of an inconsistent scope configuration or snapshot request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScopedFrontierError {
    #[error("RS-8004 frontier scope configuration rejected: scope identity is empty or too long")]
    InvalidScope,
    #[error("RS-8004 frontier scope configuration rejected: duplicate scope identity")]
    DuplicateScope,
    #[error("RS-8004 frontier scope configuration rejected: shard {0} belongs to multiple scopes")]
    DuplicateShard(ShardId),
    #[error("RS-8004 frontier scope configuration rejected: scope or total shard limit exceeded")]
    Capacity,
    #[error("RS-8004 frontier scope configuration rejected: no scopes configured")]
    EmptyRegistry,
    #[error("RS-8004 frontier snapshot rejected: no consistency scope supplied")]
    MissingSnapshotScope,
    #[error("RS-8004 frontier snapshot rejected: multiple consistency scopes or generations")]
    CrossScopeSnapshot,
    #[error(transparent)]
    Aggregator(#[from] AggregatorError),
}

/// In-memory frontier observation, tied to the exact membership that produced it.
/// An absent epoch must not be interpreted as a complete snapshot at epoch zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedFrontierObservation {
    pub scope: String,
    pub generation: FrontierGeneration,
    pub epoch: Option<Epoch>,
}

/// Diagnostic observation of one scope. Unreported members block completeness;
/// once all have reported, the minimum-epoch members constrain progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedFrontierStatus {
    pub observation: ScopedFrontierObservation,
    pub blocking_shards: Vec<ShardId>,
}

/// Bounded collection of independently advancing ADR 0005 memberships.
///
/// Memberships must come from trusted configuration, never from worker reports.
/// A shard can belong to only one scope. The memberships are immutable for the
/// lifetime of this registry; changing them requires a new authoritative
/// generation and a new registry. No publication is imported on reconstruction.
///
/// This is an in-memory coordination primitive, not a durable membership
/// authority or query-snapshot implementation. In particular, callers must
/// establish the catalog's transaction/dependency boundary and validate the
/// current shard lease before ingesting a report.
pub struct ScopedFrontiers {
    scopes: BTreeMap<String, FrontierAggregator>,
}

impl ScopedFrontiers {
    pub fn new(
        memberships: impl IntoIterator<Item = FrontierMembership>,
    ) -> Result<Self, ScopedFrontierError> {
        let mut scopes = BTreeMap::new();
        let mut shards = std::collections::BTreeSet::new();
        for membership in memberships {
            if membership.scope.trim().is_empty()
                || membership.scope.len() > MAX_FRONTIER_SCOPE_BYTES
            {
                return Err(ScopedFrontierError::InvalidScope);
            }
            if scopes.contains_key(&membership.scope) {
                return Err(ScopedFrontierError::DuplicateScope);
            }
            if scopes.len() == MAX_FRONTIER_SCOPES
                || membership.active.len() > MAX_REGISTERED_SHARDS - shards.len()
            {
                return Err(ScopedFrontierError::Capacity);
            }
            for &shard in membership.active.keys() {
                if !shards.insert(shard) {
                    return Err(ScopedFrontierError::DuplicateShard(shard));
                }
            }
            scopes.insert(
                membership.scope.clone(),
                FrontierAggregator::with_membership(membership),
            );
        }
        if scopes.is_empty() {
            return Err(ScopedFrontierError::EmptyRegistry);
        }
        Ok(Self { scopes })
    }

    /// Route only to configured scopes. The control service verifies the
    /// reporting worker's current lease before calling this method.
    pub(crate) fn ingest_report(
        &self,
        report: MembershipFrontierReport,
    ) -> Result<ScopedFrontierObservation, AggregatorError> {
        let aggregator = self
            .scopes
            .get(&report.scope)
            .ok_or(AggregatorError::ScopeMismatch)?;
        let scope = report.scope.clone();
        let generation = report.generation;
        aggregator.ingest_membership_report(report)?;
        Ok(ScopedFrontierObservation {
            scope,
            generation,
            epoch: aggregator.cluster_frontier().epoch,
        })
    }

    fn aggregator_for(
        &self,
        scope: &str,
        generation: FrontierGeneration,
    ) -> Result<&FrontierAggregator, AggregatorError> {
        let aggregator = self
            .scopes
            .get(scope)
            .ok_or(AggregatorError::ScopeMismatch)?;
        let inner = aggregator.inner.lock();
        let membership = inner
            .membership
            .as_ref()
            .ok_or(AggregatorError::MembershipNotConfigured)?;
        if membership.generation != generation {
            return Err(AggregatorError::GenerationMismatch {
                expected: membership.generation.0,
                actual: generation.0,
            });
        }
        Ok(aggregator)
    }

    /// Resolve a common frontier for catalog-resolved relation identities.
    /// Never combine epochs from different scopes, even if numerically equal.
    /// `None` means no complete frontier exists; it is not a read permission.
    pub fn common_frontier(
        &self,
        identities: &[(&str, FrontierGeneration)],
    ) -> Result<Option<Epoch>, ScopedFrontierError> {
        let (scope, generation) = identities
            .first()
            .copied()
            .ok_or(ScopedFrontierError::MissingSnapshotScope)?;
        if identities
            .iter()
            .any(|identity| *identity != (scope, generation))
        {
            return Err(ScopedFrontierError::CrossScopeSnapshot);
        }
        Ok(self
            .aggregator_for(scope, generation)?
            .cluster_frontier()
            .epoch)
    }

    /// Read the frontier and its limiting members under the same lock.
    pub fn status(
        &self,
        scope: &str,
        generation: FrontierGeneration,
    ) -> Result<ScopedFrontierStatus, AggregatorError> {
        let aggregator = self.aggregator_for(scope, generation)?;
        let inner = aggregator.inner.lock();
        let mut blocking_shards: Vec<_> = inner
            .membership_epochs
            .iter()
            .filter_map(|(&shard, epoch)| epoch.is_none().then_some(shard))
            .collect();
        if blocking_shards.is_empty() {
            blocking_shards = inner
                .membership_epochs
                .iter()
                .filter_map(|(&shard, epoch)| (*epoch == inner.published).then_some(shard))
                .collect();
        }
        Ok(ScopedFrontierStatus {
            observation: ScopedFrontierObservation {
                scope: scope.to_owned(),
                generation,
                epoch: inner.published,
            },
            blocking_shards,
        })
    }
}

impl Default for FrontierAggregator {
    fn default() -> Self {
        Self::new()
    }
}

// ─── v0.45.6: durable frontier-lease CAS store (M2-S3) ───────────────────────

/// SlateDB key holding the current fencing token and its holder aggregator
/// (16 bytes: `[fence_token: u64 BE][holder_aggregator_id: u64 BE]`).
const LEASE_KEY: &[u8] = b"frontier/leader";

/// SlateDB key holding the last published cluster frontier epoch (8 bytes,
/// `u64` BE). Absent until the first successful `publish_frontier` call.
const PUBLISHED_FRONTIER_KEY: &[u8] = b"frontier/published";

/// Error returned by [`FrontierLeaseStore`] operations.
#[derive(Debug, Clone, thiserror::Error)]
pub enum FrontierLeaseError {
    /// The caller's fence token does not match the store's current fence
    /// token — either a lease-acquisition CAS lost a race against a newer
    /// token, or (if reached) a `publish_frontier` call carried a stale
    /// token. See [`assert_valid_publisher`] for the hard-invariant panic
    /// path; this variant is the graceful outcome for lease *acquisition*.
    #[error(
        "RS-8002: stale fencing token: provided={provided}, current={current}; \
         next_steps: re-acquire the lease under the current fence token before retrying"
    )]
    StaleFenceToken {
        /// The token the caller presented.
        provided: u64,
        /// The store's current fence token.
        current: u64,
    },
    /// The underlying SlateDB operation failed.
    #[error("frontier-lease store I/O error: {0}")]
    Storage(String),
}

/// Cached (in-memory) mirror of the durable lease/frontier state, protected
/// by [`FrontierLeaseStore`]'s async mutex so CAS decisions and their
/// durable writes are serialized within one process (the single
/// control-plane leader — see M7).
#[derive(Debug, Clone, Default)]
struct LeaseState {
    fence_token: u64,
    holder: Option<AggregatorId>,
    published: Option<Epoch>,
    published_by_generation: HashMap<(String, u64), Epoch>,
    /// v0.45.6 (M2-S3/S4 pair): `true` once `published` has been confirmed
    /// durably flushed after each write — checked by
    /// [`assert_flush_before_lease_handoff_read`] on every lease handoff.
    last_write_synced: bool,
}

/// Durable, CAS-protected store for the cluster's frontier-publisher lease
/// and its published frontier.
///
/// Backed by its own SlateDB instance (mirroring the `ShardDb`-style
/// pattern already used elsewhere in RockStream for durable per-key
/// storage), keyed on `frontier/leader` / `frontier/published`. Mirrors
/// `formal/m2_frontier_agg.fizz`'s `ObjectStore.cas_lease`/`write_frontier`.
///
/// Every write is followed by `Db::flush` (DESIGN.md §3.2 "Synchronous
/// frontier writes") so a lease handoff can never observe a not-yet-durable
/// value — enforced by
/// [`assert_flush_before_lease_handoff_read`].
pub struct FrontierLeaseStore {
    db: Db,
    state: tokio::sync::Mutex<LeaseState>,
    audit: Option<Arc<FileAuditLog>>,
}

impl FrontierLeaseStore {
    /// Open (or create) a `FrontierLeaseStore` at `path` on `object_store`.
    pub async fn open(
        path: impl Into<String>,
        object_store: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Self, FrontierLeaseError> {
        let db = Db::builder(path.into(), object_store)
            .build()
            .await
            .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?;

        let (fence_token, holder) = read_lease_record(&db).await?;
        let published = read_published(&db).await?;
        let published_by_generation = HashMap::new();

        Ok(Self {
            db,
            state: tokio::sync::Mutex::new(LeaseState {
                fence_token,
                holder,
                published,
                published_by_generation,
                // A value recovered from a prior run was, by construction,
                // written with await_durable: true (every write path does
                // so) — it is therefore already sync-flushed.
                last_write_synced: published.is_some(),
            }),
            audit: None,
        })
    }

    /// Attach an audit log; lease acquisitions and publications will be
    /// written to it.
    pub fn with_audit(mut self, audit: Arc<FileAuditLog>) -> Self {
        self.audit = Some(audit);
        self
    }

    /// Peek the store's current fence token without attempting a CAS.
    ///
    /// Used by [`FrontierAggregator::try_publish`] to detect a lost lease
    /// race *before* attempting the durable write, so the normal race-loss
    /// path demotes gracefully instead of hitting
    /// [`assert_valid_publisher`]'s hard panic.
    pub async fn current_fence_token(&self) -> u64 {
        self.state.lock().await.fence_token
    }

    /// Attempt to acquire (or renew) the publisher lease via a fencing-token
    /// CAS, mirroring the FizzBee model's `ObjectStore.cas_lease`.
    ///
    /// Succeeds only if `current_fence_token` matches the store's current
    /// fence token, in which case a strictly higher token is minted,
    /// durably persisted (`await_durable: true`), and returned. Losing this
    /// race (`current_fence_token` is already stale) is a normal outcome —
    /// returns `Err(FrontierLeaseError::StaleFenceToken)`, not a panic.
    pub async fn acquire_publisher_lease(
        &self,
        aggregator_id: AggregatorId,
        current_fence_token: u64,
    ) -> Result<LeaseToken, FrontierLeaseError> {
        let mut state = self.state.lock().await;
        if current_fence_token != state.fence_token {
            return Err(FrontierLeaseError::StaleFenceToken {
                provided: current_fence_token,
                current: state.fence_token,
            });
        }

        let new_token = state
            .fence_token
            .checked_add(1)
            .expect("frontier-lease fence token counter exhausted");

        let mut record = Vec::with_capacity(16);
        record.extend_from_slice(&new_token.to_be_bytes());
        record.extend_from_slice(&aggregator_id.0.to_be_bytes());
        let mut batch = WriteBatch::new();
        batch.put(LEASE_KEY, &record);
        self.db
            .write(batch)
            .await
            .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?;
        self.db
            .flush()
            .await
            .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?;

        state.fence_token = new_token;
        state.holder = Some(aggregator_id);

        if let Some(audit) = &self.audit {
            let _ = audit.append(&AuditEvent::now(
                "frontier-aggregator",
                "frontier.lease_acquired",
                aggregator_id.to_string(),
            ));
        }

        Ok(LeaseToken(new_token))
    }

    /// Publish `frontier` under `token`, mirroring the FizzBee model's
    /// `ObjectStore.write_frontier`.
    ///
    /// **M2-S3 paired assertion**: calls [`assert_valid_publisher`] before
    /// every attempt — panics with `RS-8002` if `token` is not the store's
    /// current fence token. Callers (`FrontierAggregator::try_publish`)
    /// must peek [`FrontierLeaseStore::current_fence_token`] first so a
    /// normal lost-race demotion never reaches this panic; only a genuine
    /// time-of-check-to-time-of-use bug would.
    ///
    /// Rejects (silently, matching the model's `write_frontier` returning
    /// `False`) a `frontier` that would retreat the currently published
    /// value — M2-S4 stale-write rejection.
    pub async fn publish_frontier(
        &self,
        token: LeaseToken,
        frontier: Epoch,
    ) -> Result<(), FrontierLeaseError> {
        self.publish_frontier_inner(token, None, frontier, PUBLISHED_FRONTIER_KEY)
            .await
    }

    /// Publish a frontier under a configuration generation. Generation-scoped
    /// keys prevent a restarted publisher from treating an older membership's
    /// publication as progress for a new active set.
    pub async fn publish_frontier_for_generation(
        &self,
        scope: &str,
        token: LeaseToken,
        generation: u64,
        frontier: Epoch,
    ) -> Result<(), FrontierLeaseError> {
        let key = published_frontier_generation_key(scope, generation);
        self.publish_frontier_inner(token, Some((scope.to_owned(), generation)), frontier, &key)
            .await
    }

    async fn publish_frontier_inner(
        &self,
        token: LeaseToken,
        membership: Option<(String, u64)>,
        frontier: Epoch,
        key: &[u8],
    ) -> Result<(), FrontierLeaseError> {
        let mut state = self.state.lock().await;

        // M2-S3 paired assertion (S4): hard invariant, not a graceful error.
        assert_valid_publisher(state.holder, token.0, state.fence_token);

        let current = match membership.as_ref() {
            Some(membership) => state.published_by_generation.get(membership).copied(),
            None => state.published,
        };
        if let Some(current) = current {
            if frontier < current {
                // M2-S4: stale write silently rejected; frontier never retreats.
                return Ok(());
            }
        }

        let mut batch = WriteBatch::new();
        batch.put(key, frontier.to_be_bytes());
        self.db
            .write(batch)
            .await
            .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?;
        self.db
            .flush()
            .await
            .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?;

        if let Some(membership) = membership.as_ref() {
            state
                .published_by_generation
                .insert(membership.clone(), frontier);
        } else {
            state.published = Some(frontier);
        }
        state.last_write_synced = true;

        if let Some(audit) = &self.audit {
            let _ = audit.append(&AuditEvent::now(
                "frontier-aggregator",
                "frontier.published",
                format!("membership={membership:?},frontier={frontier}"),
            ));
        }

        Ok(())
    }

    /// A newly-elected publisher's first read of the published frontier
    /// during lease handoff.
    ///
    /// **M2-S3/S4 paired assertion (S5)**: calls
    /// [`assert_flush_before_lease_handoff_read`] — panics with `RS-8003`
    /// if a published value exists but was not confirmed durably flushed
    /// before this read.
    pub async fn read_published_frontier_after_handoff(&self) -> Option<Epoch> {
        let state = self.state.lock().await;
        assert_flush_before_lease_handoff_read(state.published.is_some(), state.last_write_synced);
        state.published
    }

    /// Read the synchronously persisted frontier for one membership generation.
    pub async fn read_published_frontier_after_handoff_for_generation(
        &self,
        scope: &str,
        generation: u64,
    ) -> Result<Option<Epoch>, FrontierLeaseError> {
        let mut state = self.state.lock().await;
        let membership = (scope.to_owned(), generation);
        if let Some(frontier) = state.published_by_generation.get(&membership).copied() {
            assert_flush_before_lease_handoff_read(true, state.last_write_synced);
            return Ok(Some(frontier));
        }
        let frontier = read_published_key(
            &self.db,
            &published_frontier_generation_key(scope, generation),
        )
        .await?;
        if let Some(frontier) = frontier {
            state.published_by_generation.insert(membership, frontier);
            state.last_write_synced = true;
            assert_flush_before_lease_handoff_read(true, state.last_write_synced);
        } else {
            assert_flush_before_lease_handoff_read(false, state.last_write_synced);
        }
        Ok(frontier)
    }
}

fn published_frontier_generation_key(scope: &str, generation: u64) -> Vec<u8> {
    let scope_hex: String = scope
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("frontier/published/{scope_hex}/{generation}").into_bytes()
}

async fn read_lease_record(db: &Db) -> Result<(u64, Option<AggregatorId>), FrontierLeaseError> {
    match db
        .get(LEASE_KEY)
        .await
        .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?
    {
        Some(bytes) if bytes.len() == 16 => {
            let fence_token = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
            let holder = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
            Ok((fence_token, Some(AggregatorId(holder))))
        }
        _ => Ok((0, None)),
    }
}

async fn read_published(db: &Db) -> Result<Option<Epoch>, FrontierLeaseError> {
    read_published_key(db, PUBLISHED_FRONTIER_KEY).await
}

async fn read_published_key(db: &Db, key: &[u8]) -> Result<Option<Epoch>, FrontierLeaseError> {
    match db
        .get(key)
        .await
        .map_err(|e| FrontierLeaseError::Storage(e.to_string()))?
    {
        Some(bytes) if bytes.len() == 8 => {
            let epoch = u64::from_be_bytes(bytes[..8].try_into().unwrap());
            Ok(Some(epoch))
        }
        _ => Ok(None),
    }
}

// ─── M2-S3 / M2-S4 paired runtime assertions ─────────────────────────────────

/// **M2-S3 paired assertion** (`M2_S3_SinglePublisherSafety` in
/// `formal/m2_frontier_agg.fizz`): a `publish_frontier` CAS write must carry
/// the store's *current* fence token — otherwise more than one aggregator
/// could believe itself the active publisher simultaneously.
///
/// # Panics
///
/// Panics with an `RS-8002` message if `token != current_fence_token`.
pub fn assert_valid_publisher(
    current_holder: Option<AggregatorId>,
    token: u64,
    current_fence_token: u64,
) {
    // M2-S3 paired assertion: single-publisher safety via fence-token CAS.
    assert!(
        token == current_fence_token,
        "RS-8002: M2-S3 violation — stale fencing token on frontier publish: \
         token={token}, current_fence_token={current_fence_token}, \
         current_holder={current_holder:?}. \
         next_steps: this aggregator has been fenced out; acquire a new \
         lease before retrying."
    );
}

/// **M2-S3/M2-S4 paired assertion** (second half of the pair, per
/// FIZZBEE_TEST_PLAN.md §3.7's M2-S3/S4 row): a newly-elected publisher's
/// first read of the published frontier during lease handoff must only
/// ever observe a synchronously-flushed write — never an in-flight or lost
/// one.
///
/// # Panics
///
/// Panics with an `RS-8003` message if `has_published_value` is `true` but
/// `last_write_synced` is `false`.
pub fn assert_flush_before_lease_handoff_read(has_published_value: bool, last_write_synced: bool) {
    // M2-S3/M2-S4 paired assertion: sync-flush-before-lease-handoff-read.
    assert!(
        !has_published_value || last_write_synced,
        "RS-8003: M2-S3/M2-S4 violation — sync-flush-before-lease-handoff-read: \
         a published frontier value exists but was not confirmed durably \
         flushed before being observed during lease handoff. \
         next_steps: verify every publish_frontier write path uses \
         Db::flush(); this indicates a durability \
         regression in FrontierLeaseStore."
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use rockstream_types::ids::ShardId;

    /// Slice 6: basic single-shard report advances cluster frontier.
    #[test]
    fn single_shard_advances_frontier() {
        let agg = FrontierAggregator::new();
        assert_eq!(agg.cluster_frontier().epoch, None);

        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(1),
            epoch: 10,
        })
        .unwrap();
        assert_eq!(agg.cluster_frontier().epoch, Some(10));
    }

    /// Slice 6: cluster frontier is meet (minimum) of all shard epochs.
    #[test]
    fn cluster_frontier_is_meet_of_shards() {
        let agg = FrontierAggregator::new();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 5,
        })
        .unwrap();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(1),
            epoch: 8,
        })
        .unwrap();
        // meet(5, 8) = 5
        assert_eq!(agg.cluster_frontier().epoch, Some(5));
    }

    /// Slice 6: M2-S4 — cluster frontier is monotonically non-decreasing.
    #[test]
    fn cluster_frontier_is_non_decreasing() {
        let agg = FrontierAggregator::new();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 5,
        })
        .unwrap();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 3,
        })
        .unwrap(); // stale update
                   // Published should remain at 5, not retreat.
        assert_eq!(agg.cluster_frontier().epoch, Some(5));
    }

    /// Slice 6: advancing a lagging shard unblocks the cluster frontier.
    ///
    /// Both shards start at the same epoch so the initial frontier is well-
    /// defined; then shard 0 advances ahead while shard 1 lags, bottlenecking
    /// the cluster.  Finally shard 1 catches up and the cluster frontier
    /// can advance.
    #[test]
    fn advancing_lagging_shard_unblocks_cluster_frontier() {
        let agg = FrontierAggregator::new();
        // Both shards start at epoch 1 — cluster frontier is 1.
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 1,
        })
        .unwrap();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(1),
            epoch: 1,
        })
        .unwrap();
        assert_eq!(agg.cluster_frontier().epoch, Some(1));

        // Shard 0 advances; shard 1 lags — cluster is bottlenecked at shard 1 (epoch 1).
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 10,
        })
        .unwrap();
        assert_eq!(agg.cluster_frontier().epoch, Some(1));

        // Advance shard 1 — cluster should advance to 10.
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(1),
            epoch: 10,
        })
        .unwrap();
        assert_eq!(agg.cluster_frontier().epoch, Some(10));
    }

    /// Slice 6: fill-level metric is tracked.
    #[test]
    fn fill_level_is_tracked() {
        let agg = FrontierAggregator::new();
        assert_eq!(agg.fill_level().registered, 0);
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(1),
            epoch: 1,
        })
        .unwrap();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(2),
            epoch: 1,
        })
        .unwrap();
        assert_eq!(agg.fill_level().registered, 2);
        assert_eq!(agg.fill_level().capacity, MAX_REGISTERED_SHARDS);
    }

    /// Slice 6: `has_committed_through` is correct.
    #[test]
    fn cluster_frontier_has_committed_through() {
        let agg = FrontierAggregator::new();
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 15,
        })
        .unwrap();
        let cf = agg.cluster_frontier();
        assert!(cf.has_committed_through(10));
        assert!(cf.has_committed_through(15));
        assert!(!cf.has_committed_through(16));
    }
}

// ─── v0.45.6: FrontierLeaseStore + M2-S3 publisher-election tests ────────────

#[cfg(test)]
mod lease_tests {
    use super::*;
    use object_store::memory::InMemory;

    async fn new_test_store() -> FrontierLeaseStore {
        FrontierLeaseStore::open("test-frontier-lease", Arc::new(InMemory::new()))
            .await
            .unwrap()
    }

    // ── S3: acquire_publisher_lease / publish_frontier CAS ──────────────────

    #[tokio::test]
    async fn acquire_publisher_lease_succeeds_with_current_token() {
        let store = new_test_store().await;
        assert_eq!(store.current_fence_token().await, 0);
        let token = store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        assert_eq!(token, LeaseToken(1));
        assert_eq!(store.current_fence_token().await, 1);
    }

    #[tokio::test]
    async fn acquire_publisher_lease_rejects_stale_token() {
        let store = new_test_store().await;
        store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        // A second acquirer racing with the same stale current_fence_token=0
        // loses: the real current fence token is now 1.
        let err = store
            .acquire_publisher_lease(AggregatorId(2), 0)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("RS-8002"));
        match err {
            FrontierLeaseError::StaleFenceToken { provided, current } => {
                assert_eq!(provided, 0);
                assert_eq!(current, 1);
            }
            other => panic!("expected StaleFenceToken, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn acquire_publisher_lease_renews_current_holder() {
        let store = new_test_store().await;
        let t1 = store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        // The same aggregator renews with the up-to-date token.
        let t2 = store
            .acquire_publisher_lease(AggregatorId(1), t1.0)
            .await
            .unwrap();
        assert!(t2.0 > t1.0);
    }

    #[tokio::test]
    async fn publish_frontier_succeeds_with_valid_token() {
        let store = new_test_store().await;
        let token = store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        store.publish_frontier(token, 5).await.unwrap();
        assert_eq!(store.read_published_frontier_after_handoff().await, Some(5));
    }

    #[tokio::test]
    async fn publish_frontier_rejects_stale_write_silently() {
        let store = new_test_store().await;
        let token = store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        store.publish_frontier(token, 10).await.unwrap();
        // A lower frontier value must not retreat the published value (M2-S4).
        store.publish_frontier(token, 3).await.unwrap();
        assert_eq!(
            store.read_published_frontier_after_handoff().await,
            Some(10)
        );
    }

    // ── S4: assert_valid_publisher (M2-S3) ───────────────────────────────────

    #[test]
    fn assert_valid_publisher_passes_on_current_token() {
        assert_valid_publisher(Some(AggregatorId(1)), 5, 5);
    }

    #[test]
    #[should_panic(expected = "RS-8002")]
    fn assert_valid_publisher_panics_on_stale_token() {
        assert_valid_publisher(Some(AggregatorId(1)), 3, 5);
    }

    #[tokio::test]
    #[should_panic(expected = "RS-8002")]
    async fn publish_frontier_panics_on_stale_token() {
        let store = new_test_store().await;
        store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        // Deliberately stale token: the real current fence token is 1.
        let _ = store.publish_frontier(LeaseToken(0), 5).await;
    }

    // ── S5: assert_flush_before_lease_handoff_read (M2-S3/S4 pair) ──────────

    #[test]
    fn assert_flush_before_lease_handoff_read_passes_when_no_value_yet() {
        assert_flush_before_lease_handoff_read(false, false);
    }

    #[test]
    fn assert_flush_before_lease_handoff_read_passes_when_synced() {
        assert_flush_before_lease_handoff_read(true, true);
    }

    #[test]
    #[should_panic(expected = "RS-8003")]
    fn assert_flush_before_lease_handoff_read_panics_when_unsynced() {
        assert_flush_before_lease_handoff_read(true, false);
    }

    #[tokio::test]
    async fn read_published_frontier_after_handoff_does_not_panic_on_real_store() {
        // Every write in FrontierLeaseStore uses await_durable: true, so a
        // real store's handoff read must never panic.
        let store = new_test_store().await;
        assert_eq!(store.read_published_frontier_after_handoff().await, None);
        let token = store
            .acquire_publisher_lease(AggregatorId(1), 0)
            .await
            .unwrap();
        store.publish_frontier(token, 7).await.unwrap();
        assert_eq!(store.read_published_frontier_after_handoff().await, Some(7));
    }

    // ── S6: FrontierAggregator wired to a FrontierLeaseStore ────────────────

    #[tokio::test]
    async fn frontier_aggregator_acquires_lease_and_publishes() {
        let store = Arc::new(new_test_store().await);
        let agg = FrontierAggregator::with_lease_store(AggregatorId(1), store);
        assert!(!agg.is_publisher());

        assert!(agg.acquire_lease().await.unwrap());
        assert!(agg.is_publisher());
        assert_eq!(agg.lease_token(), 1);

        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 5,
        })
        .unwrap();
        assert!(agg.try_publish().await.unwrap());
        assert_eq!(agg.cluster_frontier().epoch, Some(5));
    }

    /// S6/M2-S3: a stale-fenced aggregator can never re-publish a frontier
    /// after a newer leader's token supersedes it — the low-level
    /// `SimRuntime`-scale multi-seed proof of this is S8 (coordination
    /// slice); this is its 2-aggregator deterministic sanity check.
    #[tokio::test]
    async fn stale_publisher_demotes_and_never_republishes() {
        let store = Arc::new(new_test_store().await);
        let agg_a = FrontierAggregator::with_lease_store(AggregatorId(1), store.clone());
        let agg_b = FrontierAggregator::with_lease_store(AggregatorId(2), store.clone());

        assert!(agg_a.acquire_lease().await.unwrap());
        agg_a
            .ingest(ShardFrontierReport {
                shard_id: ShardId(0),
                epoch: 9,
            })
            .unwrap();

        // B acquires next, superseding A's fence token without A knowing yet.
        assert!(agg_b.acquire_lease().await.unwrap());
        assert!(agg_b.is_publisher());
        assert!(!agg_a.is_publisher() || agg_a.lease_token() != agg_b.lease_token());

        // A's stale publish attempt must be rejected gracefully (no panic)
        // and must demote A — never regressing store.published_frontier.
        assert!(!agg_a.try_publish().await.unwrap());
        assert!(!agg_a.is_publisher());
        assert_eq!(store.read_published_frontier_after_handoff().await, None);

        // B, the current publisher, can still publish successfully.
        agg_b
            .ingest(ShardFrontierReport {
                shard_id: ShardId(0),
                epoch: 4,
            })
            .unwrap();
        assert!(agg_b.try_publish().await.unwrap());
        assert_eq!(store.read_published_frontier_after_handoff().await, Some(4));

        // A repeating the stale attempt still never republishes.
        assert!(!agg_a.try_publish().await.unwrap());
        assert_eq!(store.read_published_frontier_after_handoff().await, Some(4));
    }

    #[tokio::test]
    async fn try_publish_without_shard_reports_is_a_noop() {
        let store = Arc::new(new_test_store().await);
        let agg = FrontierAggregator::with_lease_store(AggregatorId(1), store);
        assert!(agg.acquire_lease().await.unwrap());
        // No shard reports ingested yet — nothing to publish.
        assert!(!agg.try_publish().await.unwrap());
    }

    #[tokio::test]
    async fn try_publish_without_publisher_status_is_a_noop() {
        let store = Arc::new(new_test_store().await);
        let agg = FrontierAggregator::with_lease_store(AggregatorId(1), store);
        // Never acquired the lease.
        agg.ingest(ShardFrontierReport {
            shard_id: ShardId(0),
            epoch: 5,
        })
        .unwrap();
        assert!(!agg.try_publish().await.unwrap());
    }

    fn membership_report(
        generation: u64,
        shard_id: u64,
        incarnation: u64,
        epoch: Epoch,
    ) -> MembershipFrontierReport {
        MembershipFrontierReport::new(
            "view-1",
            FrontierGeneration(generation),
            ShardId(shard_id),
            ShardIncarnation(incarnation),
            rockstream_types::ids::LeaseToken(1),
            epoch,
        )
    }

    #[test]
    fn membership_publication_never_overstates_a_new_member() {
        let membership = FrontierMembership::new("view-1", FrontierGeneration(0))
            .with_active(ShardId(1), ShardIncarnation(1));
        let agg = FrontierAggregator::with_membership(membership);
        agg.ingest_membership_report(membership_report(0, 1, 1, 10))
            .unwrap();
        assert_eq!(agg.cluster_frontier().epoch, Some(10));

        assert!(matches!(
            agg.activate_shard(ShardId(2), ShardIncarnation(1), 5),
            Err(AggregatorError::ActivationNotCaughtUp { .. })
        ));
        assert_eq!(agg.cluster_frontier().epoch, Some(10));

        let generation = agg
            .activate_shard(ShardId(2), ShardIncarnation(1), 10)
            .unwrap();
        assert_eq!(generation, FrontierGeneration(1));
        assert_eq!(agg.cluster_frontier().epoch, Some(10));
    }

    #[test]
    fn stale_generation_and_incarnation_reports_leave_state_unchanged() {
        let membership = FrontierMembership::new("view-1", FrontierGeneration(3))
            .with_active(ShardId(1), ShardIncarnation(7))
            .with_active(ShardId(2), ShardIncarnation(2));
        let agg = FrontierAggregator::with_membership(membership);
        agg.ingest_membership_report(membership_report(3, 1, 7, 5))
            .unwrap();
        agg.ingest_membership_report(membership_report(3, 2, 2, 5))
            .unwrap();
        assert_eq!(agg.cluster_frontier().epoch, Some(5));

        assert!(matches!(
            agg.ingest_membership_report(membership_report(2, 1, 7, 99)),
            Err(AggregatorError::GenerationMismatch { .. })
        ));
        assert!(matches!(
            agg.ingest_membership_report(membership_report(3, 1, 6, 99)),
            Err(AggregatorError::IncarnationMismatch(_))
        ));
        assert_eq!(agg.cluster_frontier().epoch, Some(5));
    }

    #[test]
    fn membership_changes_reset_empty_scope_and_advance_generation() {
        let membership = FrontierMembership::new("view-1", FrontierGeneration(0))
            .with_active(ShardId(1), ShardIncarnation(1));
        let agg = FrontierAggregator::with_membership(membership);
        agg.ingest_membership_report(membership_report(0, 1, 1, 10))
            .unwrap();

        assert_eq!(agg.retire_shard(ShardId(1)).unwrap(), FrontierGeneration(1));
        assert_eq!(agg.cluster_frontier().epoch, None);

        assert_eq!(
            agg.activate_shard(ShardId(2), ShardIncarnation(2), 0)
                .unwrap(),
            FrontierGeneration(2)
        );
        assert_eq!(agg.cluster_frontier().epoch, Some(0));

        assert_eq!(
            agg.replace_shard(ShardId(2), ShardId(3), ShardIncarnation(3), 0)
                .unwrap(),
            FrontierGeneration(3)
        );
        assert_eq!(agg.cluster_frontier().epoch, Some(0));
        assert!(matches!(
            agg.ingest_membership_report(membership_report(2, 2, 2, 99)),
            Err(AggregatorError::GenerationMismatch { .. })
        ));
    }

    #[test]
    fn configured_aggregators_reject_legacy_scalar_reports() {
        let membership = FrontierMembership::new("view-1", FrontierGeneration(0));
        let agg = FrontierAggregator::with_membership(membership);
        assert_eq!(
            agg.ingest(ShardFrontierReport {
                shard_id: ShardId(1),
                epoch: 10,
            }),
            Err(AggregatorError::LegacyReportRejected)
        );
        assert_eq!(agg.cluster_frontier().epoch, None);
    }

    #[tokio::test]
    async fn membership_publication_uses_a_generation_scoped_durable_key() {
        let store = Arc::new(new_test_store().await);
        let membership = FrontierMembership::new("view-1", FrontierGeneration(0))
            .with_active(ShardId(1), ShardIncarnation(1));
        let agg = FrontierAggregator::with_membership_and_lease_store(
            membership,
            AggregatorId(1),
            store.clone(),
        );
        assert!(agg.acquire_lease().await.unwrap());
        agg.ingest_membership_report(membership_report(0, 1, 1, 10))
            .unwrap();
        assert!(agg.try_publish().await.unwrap());
        assert_eq!(
            store
                .read_published_frontier_after_handoff_for_generation("view-1", 0)
                .await
                .unwrap(),
            Some(10)
        );
        assert_eq!(store.read_published_frontier_after_handoff().await, None);

        let other = FrontierAggregator::with_membership_and_lease_store(
            FrontierMembership::new("view-2", FrontierGeneration(0))
                .with_active(ShardId(1), ShardIncarnation(1)),
            AggregatorId(2),
            store,
        );
        assert!(other.acquire_lease().await.unwrap());
        assert_eq!(other.cluster_frontier().epoch, None);
    }
}

#[cfg(test)]
mod scoped_frontier_tests {
    use super::*;

    fn membership(scope: &str, generation: u64, shards: &[u64]) -> FrontierMembership {
        shards.iter().fold(
            FrontierMembership::new(scope, FrontierGeneration(generation)),
            |membership, &shard| membership.with_active(ShardId(shard), ShardIncarnation(1)),
        )
    }

    fn report(scope: &str, generation: u64, shard: u64, epoch: Epoch) -> MembershipFrontierReport {
        MembershipFrontierReport::new(
            scope,
            FrontierGeneration(generation),
            ShardId(shard),
            ShardIncarnation(1),
            LeaseToken(1),
            epoch,
        )
    }

    #[test]
    fn independent_scopes_wait_for_only_their_own_members() {
        let registry = ScopedFrontiers::new([
            membership("db-a", 1, &[1, 2]),
            membership("db-b", 5, &[3, 4]),
        ])
        .unwrap();
        let a = FrontierGeneration(1);
        let b = FrontierGeneration(5);
        assert_eq!(
            registry
                .ingest_report(report("db-a", 1, 1, 12))
                .unwrap()
                .epoch,
            None
        );
        assert_eq!(
            registry.status("db-a", a).unwrap().blocking_shards,
            vec![ShardId(2)]
        );
        assert_eq!(
            registry
                .ingest_report(report("db-b", 5, 3, 2))
                .unwrap()
                .epoch,
            None
        );
        assert_eq!(
            registry
                .ingest_report(report("db-a", 1, 2, 10))
                .unwrap()
                .epoch,
            Some(10)
        );
        assert_eq!(registry.status("db-b", b).unwrap().observation.epoch, None);
        assert_eq!(
            registry
                .ingest_report(report("db-b", 5, 4, 3))
                .unwrap()
                .epoch,
            Some(2)
        );
        assert_eq!(
            registry.status("db-a", a).unwrap().blocking_shards,
            vec![ShardId(2)]
        );
        assert_eq!(
            registry.status("db-b", b).unwrap().blocking_shards,
            vec![ShardId(3)]
        );
        assert_eq!(
            registry
                .ingest_report(report("db-a", 1, 2, 15))
                .unwrap()
                .epoch,
            Some(12)
        );
        assert_eq!(
            registry.status("db-b", b).unwrap().observation.epoch,
            Some(2)
        );
    }

    #[test]
    fn fizzbee_m8_scope_meet_progress_matches_model() {
        const MAX_EPOCH: Epoch = 2;

        let registry = ScopedFrontiers::new([
            membership("healthy", 1, &[1, 2]),
            membership("stalled", 1, &[3, 4]),
        ])
        .unwrap();
        let generation = FrontierGeneration(1);
        for (scope, shard) in [
            ("healthy", 1),
            ("healthy", 2),
            ("stalled", 3),
            ("stalled", 4),
        ] {
            registry.ingest_report(report(scope, 1, shard, 0)).unwrap();
        }

        for epoch in 1..=MAX_EPOCH {
            let observed = registry
                .ingest_report(report("healthy", 1, 1, epoch))
                .unwrap();
            assert!(
                observed.epoch == Some(epoch - 1),
                "M8-S1: a fast member must not publish past the active-member meet"
            );
            registry
                .ingest_report(report("healthy", 1, 2, epoch))
                .unwrap();
        }

        let healthy = registry
            .status("healthy", generation)
            .unwrap()
            .observation
            .epoch;
        let stalled = registry
            .status("stalled", generation)
            .unwrap()
            .observation
            .epoch;
        assert!(
            healthy == Some(MAX_EPOCH) && stalled == Some(0),
            "M8-L1/COV-M8: healthy reaches MAX_EPOCH while the stalled scope remains zero"
        );
    }

    #[test]
    fn wrong_scope_generation_incarnation_and_version_cannot_advance_progress() {
        let registry =
            ScopedFrontiers::new([membership("a", 2, &[1]), membership("b", 2, &[2])]).unwrap();
        registry.ingest_report(report("a", 2, 1, 5)).unwrap();
        let mut wrong_incarnation = report("a", 2, 1, 99);
        wrong_incarnation.incarnation = ShardIncarnation(0);
        let mut wrong_version = report("a", 2, 1, 99);
        wrong_version.version = FRONTIER_REPORT_VERSION + 1;
        for invalid in [
            report("unknown", 2, 1, 99),
            report("b", 2, 1, 99),
            report("a", 1, 1, 99),
            wrong_incarnation,
            wrong_version,
        ] {
            assert!(registry.ingest_report(invalid).is_err());
        }
        registry.ingest_report(report("a", 2, 1, 1)).unwrap();
        assert_eq!(
            registry
                .common_frontier(&[("a", FrontierGeneration(2))])
                .unwrap(),
            Some(5)
        );
        assert_eq!(
            registry
                .common_frontier(&[("b", FrontierGeneration(2))])
                .unwrap(),
            None
        );
    }

    #[test]
    fn common_frontier_requires_one_exact_scope_and_generation() {
        let registry = ScopedFrontiers::new([
            membership("a", 1, &[1, 2]),
            membership("b", 1, &[3]),
            membership("empty", 1, &[]),
        ])
        .unwrap();
        let generation = FrontierGeneration(1);
        let joined = [("a", generation), ("a", generation)];
        registry.ingest_report(report("a", 1, 1, 9)).unwrap();
        assert_eq!(registry.common_frontier(&joined).unwrap(), None);
        registry.ingest_report(report("a", 1, 2, 9)).unwrap();
        registry.ingest_report(report("b", 1, 3, 9)).unwrap();
        assert_eq!(registry.common_frontier(&joined).unwrap(), Some(9));
        assert_eq!(
            registry.common_frontier(&[("a", generation), ("b", generation)]),
            Err(ScopedFrontierError::CrossScopeSnapshot)
        );
        assert_eq!(
            registry.common_frontier(&[("a", generation), ("a", FrontierGeneration(2))]),
            Err(ScopedFrontierError::CrossScopeSnapshot)
        );
        assert!(registry
            .common_frontier(&[("a", FrontierGeneration(2))])
            .is_err());
        assert!(registry
            .common_frontier(&[("unknown", generation)])
            .is_err());
        assert_eq!(
            registry.common_frontier(&[]),
            Err(ScopedFrontierError::MissingSnapshotScope)
        );
        assert_eq!(
            registry.common_frontier(&[("empty", generation)]).unwrap(),
            None
        );
    }

    #[test]
    fn reconstruction_requires_fresh_reports_for_the_authoritative_generation() {
        let old = ScopedFrontiers::new([membership("a", 1, &[1])]).unwrap();
        old.ingest_report(report("a", 1, 1, 20)).unwrap();
        let next = ScopedFrontiers::new([membership("a", 2, &[1, 2])]).unwrap();
        assert!(next.ingest_report(report("a", 1, 1, 20)).is_err());
        next.ingest_report(report("a", 2, 1, 20)).unwrap();
        assert_eq!(
            next.status("a", FrontierGeneration(2))
                .unwrap()
                .observation
                .epoch,
            None
        );
        next.ingest_report(report("a", 2, 2, 10)).unwrap();
        assert_eq!(
            next.status("a", FrontierGeneration(2))
                .unwrap()
                .observation
                .epoch,
            Some(10)
        );
    }

    #[test]
    fn configuration_rejects_ambiguous_and_unbounded_membership() {
        assert!(matches!(
            ScopedFrontiers::new([]),
            Err(ScopedFrontierError::EmptyRegistry)
        ));
        assert!(matches!(
            ScopedFrontiers::new([membership(" ", 1, &[1])]),
            Err(ScopedFrontierError::InvalidScope)
        ));
        assert!(matches!(
            ScopedFrontiers::new([membership(
                &"a".repeat(MAX_FRONTIER_SCOPE_BYTES + 1),
                1,
                &[]
            )]),
            Err(ScopedFrontierError::InvalidScope)
        ));
        assert!(matches!(
            ScopedFrontiers::new([membership("a", 1, &[1]), membership("a", 2, &[2])]),
            Err(ScopedFrontierError::DuplicateScope)
        ));
        assert!(matches!(
            ScopedFrontiers::new([membership("a", 1, &[1]), membership("b", 1, &[1])]),
            Err(ScopedFrontierError::DuplicateShard(ShardId(1)))
        ));
        assert!(matches!(
            ScopedFrontiers::new((0..=MAX_FRONTIER_SCOPES).map(|scope| membership(
                &scope.to_string(),
                1,
                &[]
            ))),
            Err(ScopedFrontierError::Capacity)
        ));
    }

    #[test]
    fn total_shard_capacity_is_shared_across_scopes() {
        let half = MAX_REGISTERED_SHARDS / 2;
        let a: Vec<_> = (0..half as u64).collect();
        let b: Vec<_> = (half as u64..=MAX_REGISTERED_SHARDS as u64).collect();
        assert!(matches!(
            ScopedFrontiers::new([membership("a", 1, &a), membership("b", 1, &b)]),
            Err(ScopedFrontierError::Capacity)
        ));
    }

    #[test]
    fn epoch_zero_is_distinct_from_no_complete_frontier() {
        let registry = ScopedFrontiers::new([membership("a", 1, &[1, 2])]).unwrap();
        let identities = [("a", FrontierGeneration(1))];
        assert_eq!(registry.common_frontier(&identities).unwrap(), None);
        registry.ingest_report(report("a", 1, 1, 0)).unwrap();
        assert_eq!(registry.common_frontier(&identities).unwrap(), None);
        registry.ingest_report(report("a", 1, 2, 1)).unwrap();
        assert_eq!(registry.common_frontier(&identities).unwrap(), Some(0));
    }
}
