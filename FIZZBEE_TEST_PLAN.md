# RockStream Formal Verification Plan (FizzBee)

## Issue 403: automatic dispatch at committed membership frontiers

Automatic elasticity adds a guarded entry to the existing M4/M6 handoff, not a
second lease transition. Admission requires an exact complete workload epoch
under the current lease incarnation for every virtual shard. Missing/stale
members, duplicate epochs and exhausted epoch counters cannot authorize a move;
membership changes reset the policy window. The durable MigrateShard request
records the triggering generation/frontier and expected donor fence before
dispatch. Restart uses the canonical operation reconciler, and lease transfer
rechecks both leadership and donor identity. Workload activation increments the
direct-routing topology epoch. The source-completion and automatic-dispatch
regressions exercise these guards and exact stored request contents. M4 single
ownership and M6 recovery invariants remain the protocol safety gate; the
multi-process elasticity/freshness qualification is separate empirical evidence.
The same entry guard also handles draining donors. A drain does not close all
writers up front: each shard uses the canonical migration executor, and worker
decommission is guarded by an empty ownership set. CPU samples are advisory and
cannot change the commit clock. Retrying a terminal failed move creates a new
frontier-scoped operation identity and still requires the original donor fence.

## Issue 403: advisory cache preparation before ownership

The migration and legacy drain executors send `WarmShardCache` to the recipient
under the donor's current fence before lease transfer. The recipient opens only
raw ObjectStore references: it cannot acquire a SlateDB writer or advance a
frontier during this stage. Cache preparation has one range in flight, a 4 MiB
I/O cap, a two-second worker deadline, and a three-second control deadline.
Object-associated heat is confined to the shard's authorized storage scopes;
malformed, future and expired hints are dropped. Cache misses or failures are
advisory and cannot alter M4/M6 ownership decisions. Exact-byte cache and backend
I/O regressions verify warming reaches the same cache used by foreground SST
reads. The handshake regression verifies the donor fence remains current until
preparation is acknowledged. No new durable ownership state is introduced.

**Status**: v1.0 — authoritative MDD specification for formal verification of
RockStream's distributed coordination protocols.

**Scope**: This document defines *what* must be formally model-checked in
[FizzBee](https://fizzbee.io) before the corresponding Rust implementation is
written, *how* RockStream's architecture maps onto FizzBee's role/channel/action
model, *which* safety and liveness invariants must hold, and *when* each
specification must pass relative to the phase gates in
[NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md).

FizzBee is a model checker with a Starlark (Python-dialect) specification
language. It is used here as a **design-time correctness oracle** that sits one
level above the Rust `SimRuntime` deterministic-simulation harness
([DESIGN.md §17](DESIGN.md)). The two are complementary:

| Layer | Tool | Verifies | Granularity |
|---|---|---|---|
| Design (this doc) | FizzBee | Protocol *logic* is correct under all interleavings and faults | Abstract state machine |
| Implementation ([DESIGN.md §17](DESIGN.md)) | `SimRuntime` + `buggify!()` | The Rust *code* faithfully implements the verified protocol | Byte-level state, real encodings |

The contract between the two layers is explicit: **every invariant proved in
FizzBee (this document) becomes a paired `assert!` in the Rust implementation**
(the "TigerBeetle-Style Assertion Discipline" of [DESIGN.md §17.3](DESIGN.md)).
FizzBee proves the invariant is *true of the design*; the runtime assertion
proves the *code never violates it*. A FizzBee model without a corresponding
runtime assertion pair is incomplete, and vice versa.

> **Guiding rule.** FizzBee is not a substitute for `SimRuntime`. It is the
> formal justification for the invariants `SimRuntime` checks. We model the
> *coordination skeleton* in FizzBee (epochs, frontiers, leases, 2PC), never the
> data-plane Z-set algebra (that is the oracle's job, per
> [NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Testing Strategy).

---

## Table of Contents

1. [Verification Scope & Strategy](#1-verification-scope--strategy)
2. [FizzBee Model Architecture](#2-fizzbee-model-architecture)
3. [Invariant Assertions](#3-invariant-assertions)
4. [Phased Implementation Roadmap](#4-phased-implementation-roadmap)
5. [Appendix A: Spec File Inventory](#appendix-a-spec-file-inventory)
6. [Appendix B: FizzBee Construct Reference](#appendix-b-fizzbee-construct-reference)

---

## 1. Verification Scope & Strategy

### 1.1 What Is In Scope

Formal modeling targets **distributed state transitions** only — the points
where correctness depends on the interleaving of independent processes,
partial failure, and message reordering. Four protocols meet this bar and are
mandatory verification targets.

#### M1 — CALM Epoch-Commit Protocol & Per-Shard `WriteBatch` Atomicity

References: [DESIGN.md §8.4](DESIGN.md), [§9](DESIGN.md),
[NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 1, Phase 4.

The model abstracts the per-shard atomic commit
([DESIGN.md §9](DESIGN.md): all `op_state`, `view_output`, `shuffle_outbox`,
`shuffle_inbox`, and `shard_meta/0x06 0xFR` frontier mutations land in one
SlateDB `WriteBatch`) and the CALM invariant
([DESIGN.md §8.4](DESIGN.md): an epoch *N* is globally committed iff every
contributing shard's persisted frontier satisfies `frontier ≥ N`, verifiable by
any reader of the object store with no coordinator).

The durable shuffle catch-up helper currently persists its inbox marker before
the inlet handoff, outside the operator's epoch commit. The closed-inlet retry
test covers explicit rejection and retry; it does not establish atomicity with
operator state or recovery of a marker left before delivery. Concurrent
catch-up and owning-epoch recovery remain unqualified (issue #321).

Verification targets:
- `WriteBatch` is **all-or-nothing**: a crash mid-commit leaves the shard at
  epoch `N-1`, never a torn state where the frontier advanced but state did not
  (or vice versa).
- Epoch frontiers are **monotone per shard**: a recovered writer never publishes
  a frontier below the last durably committed one ([DESIGN.md §9.2](DESIGN.md)).
- The **cluster-committed epoch is a monotone predicate** (CALM): once globally
  committed it never retreats, and the predicate is decidable from per-shard
  persisted frontiers alone.
- **Idempotent replay**: re-running the same epoch's `WriteBatch` after crash is
  a no-op because every write is keyed by `(epoch, op_id, port, seq)`.

#### M2 — Asynchronous Frontier Aggregation Protocol

References: [DESIGN.md §3.2](DESIGN.md), [§8.3–§8.6](DESIGN.md),
[NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 5.

The model abstracts per-shard frontier reporting
([DESIGN.md §8.3](DESIGN.md)), worker-local hierarchical meet
([DESIGN.md §8.6](DESIGN.md)), the elected-publisher lease among
frontier-aggregator processes ([DESIGN.md §3.2](DESIGN.md)), and the published
cluster vector frontier.

Verification targets:
- **Meet correctness under reordering**: arbitrary reorderings/delays of
  per-shard frontier reports converge to the same cluster vector frontier as
  serial in-order delivery (associativity + commutativity of the antichain
  meet, exploited for hierarchical aggregation).
- **Pessimistic staleness only**: the published aggregate is always `≤` the true
  cluster-committed frontier; it may lag but never overshoots (no GC of state a
  reader could still observe).
- **Single-publisher safety**: the lease-based leader election
  ([DESIGN.md §3.2](DESIGN.md)) guarantees at most one process writes the
  committed-frontier key at any time, even across lease expiry + failover, using
  fencing-token semantics — **not** Raft.
- **Synchronous-flush ordering**: a new leader never reads a stale
  committed-frontier value that a fenced predecessor failed to flush
  ([DESIGN.md §3.2](DESIGN.md): `sync: true` requirement).

#### M3 — Two-Phase Commit for Exactly-Once Sinks

References: [DESIGN.md §11.4](DESIGN.md),
[NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 6.

The model abstracts the sink 2PC (`pre_commit(epoch, rows)` →
`commit(epoch, checkpoint_id)`), the `sink_state/` durable marker, and the
three `SinkIdempotencyProfile` recovery dispatch paths
([DESIGN.md §11.4](DESIGN.md): `NativeIdempotent`, `FencingTokenRequired`,
`CheckBeforeCommit`).

Verification targets:
- **Exactly-once delivery**: for every committed cluster checkpoint, each output
  epoch is delivered to the external system *exactly once* across any crash
  interleaving (no loss, no duplicate).
- **Recovery dispatch soundness**: each idempotency profile's recovery path
  (`CheckBeforeCommit` query-then-act, `FencingTokenRequired` token check,
  `NativeIdempotent` direct re-commit) is idempotent at every crash point
  (before `pre_commit`, between `pre_commit` and `commit`, during `commit`).
- **Checkpoint coupling**: a sink epoch is committed *only after* its cluster
  checkpoint is durably committed, so a checkpoint rollback can never strand a
  delivered-but-unrecorded output.

#### M4 — Worker Self-Fencing & Lease Transitions Under Partition

References: [DESIGN.md §10.4](DESIGN.md), [§11.5](DESIGN.md),
[§11.6](DESIGN.md), [NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md)
Phase 6.

The model abstracts the shard writer lease, the control-plane failure detector
(`dead_after`), worker self-fencing (`self_fence_after`,
[DESIGN.md §11.6](DESIGN.md)), SlateDB manifest fence-epoch enforcement
([DESIGN.md §9.2](DESIGN.md)), and fault-driven reassignment
([DESIGN.md §10.4](DESIGN.md)).

Verification targets:
- **Single-writer safety (no split-brain)**: at no reachable state do two
  workers both successfully commit to the same shard. This must hold even when a
  partitioned-but-alive worker races the new owner — the SlateDB fence epoch is
  the backstop, self-fencing is the optimization.
- **Self-fence timing correctness**: the inequality
  `dead_after < self_fence_after < 2 × shard_recovery_budget`
  ([DESIGN.md §11.6](DESIGN.md)) is a sufficient condition for the partitioned
  worker to stop committing before the new owner acquires the lease — modeled as
  a logical-step ordering, not wall-clock.
- **Recovery liveness**: after any single-worker partition or crash, some worker
  eventually re-acquires every orphaned shard's lease and resumes committing
  epochs (the [DESIGN.md §11.5](DESIGN.md) recovery-time invariant, modeled as
  eventual progress, not a wall-clock bound).
- **Frontier-report fencing**: after reassignment, a delayed report from the
  former worker is rejected; the model records a report token only while it
  matches the current shard lease. The exact frontier value and RPC response
  remain covered by the real-process test.

### 1.2 What Is Explicitly Out of Scope

The following are deliberately **not** modeled in FizzBee. They are either
data-plane concerns covered by the oracle, or implementation concerns covered by
`SimRuntime`, and modeling them in FizzBee would add state-space cost without
verifying coordination logic.

| Out of scope | Covered instead by |
|---|---|
| Z-set algebra / `incremental == batch` equivalence | `rockstream-oracle` + DataFusion ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 1–3) |
| Operator semantics (MIN/MAX, joins, windows, Top-K) | Oracle property tests |
| Read-only `EXPLAIN INCREMENTAL ANALYZE` worker-statistics request/response | Control-worker TCP and gateway pgwire integration tests; it does not mutate lease, frontier, checkpoint, or workload state |
| Arrangement byte encodings, key schemes | `SimRuntime` paired assertions ([DESIGN.md §17.3](DESIGN.md)) |
| SlateDB internal LSM/compaction behavior, including arrangement Bloom filtering and NVMe tiered caching | SlateDB determinism gate ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 0) and arrangement lookup benchmarks |
| pgwire protocol, SQL compilation, planner | Integration tests (Phase 7) |
| Performance / throughput / latency budgets | `criterion` benchmarks, real-object-store integration |
| Recursion fixed-point convergence (inner-time) | Deferred — model only if Phase 4 distributed recursion destabilizes |
| Cold-tier Iceberg snapshot lifecycle | Deferred to post-1.0 (out of the two-pillar scope) |

**Rationale.** FizzBee's value is exhaustive exploration of *interleavings and
faults* over a small abstract state machine. Data-plane correctness is a
function of single-threaded algebra, which exhaustive interleaving exploration
does not illuminate. Keeping the data plane out of the FizzBee models is what
keeps the state space tractable (Section 2.3).

Issue #295 adds a read-only worker-statistics round trip. The control service
routes it to ready workers for one workload, matches replies by connected worker
identity and stable operator ID, and returns unavailable on incomplete samples
or timeout. The TCP and pgwire integration tests cover that behavior. This path
does not change any M1–M7 lease, frontier, commit, checkpoint, or durable
workload transition, so it is recorded here as an implementation-level
diagnostic boundary rather than a new FizzBee state machine.

### 1.3 Strategy Principles

1. **Model the skeleton, abstract the payload.** Epochs are integers; Z-set
   deltas are opaque counts or omitted entirely. State variables track only what
   the safety/liveness predicates read.
2. **One protocol per spec file**, composed only where a property genuinely
   spans two protocols (e.g. M3 depends on M1's committed epoch). Composition is
   explicit and minimal.
3. **Faults are implicit first.** Lean on FizzBee's automatic injection (message
   loss, partition, thread crash, process crash) before hand-modeling anything.
   Only message *duplication*, *disk corruption*, and *Byzantine* faults require
   explicit modeling (FizzBee does not auto-inject these), and of those only
   duplication is in scope (it directly tests M3 exactly-once and M1
   idempotency).
4. **Every FizzBee invariant maps to a Rust assertion.** The mapping table in
   Section 3.7 is a delivery artifact, not documentation.
5. **A failing seed is a permanent regression.** A FizzBee counterexample for a
   protocol is translated into a named `SimRuntime` regression seed
   ([DESIGN.md §17.6](DESIGN.md)) before the model is fixed.

---

## 2. FizzBee Model Architecture

### 2.1 Role Inventory

RockStream's topology ([DESIGN.md §3](DESIGN.md)) maps directly onto FizzBee
`role` instances. Roles are the unit of fairness scoping
([FizzBee: fairness is per-role-instance](https://fizzbee.io/design/tutorials/liveness/)),
which matches RockStream's per-process failure model.

| FizzBee `role` | RockStream component | Models | Used by |
|---|---|---|---|
| `Worker` | Worker process ([DESIGN.md §3](DESIGN.md)) | Owns shard leases; runs operator tasks; commits epochs; self-fences. | M1, M4 |
| `Shard` | One SlateDB instance ([DESIGN.md §5.1](DESIGN.md)) | Durable per-shard state: `committed_epoch`, `frontier`, `fence_epoch`. | M1, M2, M4 |
| `ControlPlane` | Control plane ([DESIGN.md §3](DESIGN.md)) | Failure detector, lease grants, shard map, checkpoint index. | M2, M3, M4 |
| `FrontierAggregator` | Frontier role ([DESIGN.md §3.2](DESIGN.md)) | Per-worker meet, lease-based publisher election, committed-frontier write. | M2 |
| `ObjectStore` | Shared object storage ([DESIGN.md §4 P4](DESIGN.md)) | Durable substrate; the CALM verifiability surface; sink `_pending/` staging. | M1, M2, M3 |
| `SinkConnector` | Sink connector ([DESIGN.md §11.4](DESIGN.md)) | 2PC `pre_commit`/`commit`/`abort`; `sink_state/` marker; idempotency profile. | M3 |
| `ExternalSystem` | Kafka/S3/Postgres sink target | Records delivered outputs; models broker-side transaction timeout (duplication / abort). | M3 |
| `CheckpointCoordinator` | Cluster checkpoint coordinator ([DESIGN.md §11.2](DESIGN.md)) | Barrier injection, alignment, atomic cluster-checkpoint commit. | M3 (composed with M1) |

**Role parameterization** uses FizzBee named constructor parameters
(`Worker(NAME=i)`) and the implicit `self.__id__`. `Shard` instances carry a
`SHARD_ID`; `Worker` instances carry a `WORKER_ID`. Symmetric roles
([FizzBee symmetry reduction](https://fizzbee.io/design/tutorials/symmetry_reduction/))
are declared where instances are interchangeable (multiple identical `Shard`s,
multiple identical `FrontierAggregator`s) to collapse the state space.

### 2.2 Durability Annotations

Crash semantics are modeled with FizzBee's `@state(ephemeral=[...])` /
`@state(durable=[...])` annotations
([FizzBee fault injection](https://fizzbee.io/design/tutorials/fault-injection/)).
This is the single most important modeling decision because it determines what a
process-crash fault destroys.

| Role | Durable state | Ephemeral state | Justification |
|---|---|---|---|
| `Shard` | `committed_epoch`, `frontier`, `fence_epoch`, `sink_state` | (none — SlateDB is the durability boundary) | A shard's state survives worker crash; it lives in object storage. |
| `Worker` | `worker_id` | `held_leases`, `current_epoch_buffer`, `can_reach_control` | In-flight epoch work and lease cache are lost on crash; the worker re-registers fresh ([DESIGN.md §11.6](DESIGN.md)). |
| `ControlPlane` | `shard_map`, `leases`, `checkpoint_index`, `dead_workers` | (none in Tier-3 single-writer abstraction) | Control SlateDB is durable ([DESIGN.md §5.2](DESIGN.md)). |
| `FrontierAggregator` | (none) | `local_meet`, `is_publisher`, `lease_token` | Stateless by design ([DESIGN.md §3.2](DESIGN.md)); loss only delays publication. |
| `ObjectStore` | everything | (none) | The universal durable substrate. |
| `SinkConnector` | `pending_handle` (mirrored in `Shard.sink_state`) | `in_flight_tx` | Pending position is checkpointed; the live transaction handle is ephemeral. |
| `ExternalSystem` | `delivered_epochs`, `tx_status` | (none) | The external system is the ground truth for exactly-once. |

The `Shard`-as-durable / `Worker`-as-ephemeral split is what makes M4's
self-fencing model honest: a crashed worker loses `held_leases` and
`can_reach_control`, forcing it through re-registration, while the shard's
`fence_epoch` persists and rejects the stale writer.

### 2.3 Modeling Asynchronous Message Passing Without State Explosion

This is the central architectural concern. FizzBee offers two mechanisms; we use
both, chosen per protocol to minimize the state space.

#### Mechanism A — Channels (default, preferred)

FizzBee [channels](https://fizzbee.io/design/tutorials/channels/) model message
passing as ordinary function calls with configurable delivery semantics. We
declare typed channels per protocol edge:

| Channel | `ordering` | `delivery` | `blocking` | Rationale |
|---|---|---|---|---|
| Frontier report (`Shard → FrontierAggregator`) | `unordered` | `atmost_once` | `fire_and_forget` | Reports are idempotent, last-writer-wins; loss only delays GC ([DESIGN.md §8.4](DESIGN.md)). |
| Lease grant (`ControlPlane → Worker`) | `pairwise` | `atmost_once` | `blocking` | Grant must be acknowledged; loss is retried. |
| Sink pre-commit (`SinkConnector → ExternalSystem`) | `ordered` | `atmost_once` | `blocking` | Order matters; the 2PC handles loss. |
| Committed-frontier write (`FrontierAggregator → ObjectStore`) | `ordered` | `exactly_once` after `sync:true` | `blocking` | Models the synchronous-flush guarantee ([DESIGN.md §3.2](DESIGN.md)). |

When the caller context is **non-atomic** (a `serial`/multi-step action),
FizzBee automatically assumes RPC semantics — the message may be dropped after
send, after receive, or after the response is generated
([FizzBee channels](https://fizzbee.io/design/tutorials/channels/)). This single
property gives us *crash-or-drop at every RPC boundary for free*, which is
exactly the M3/M4 fault surface.

#### Mechanism B — Explicit message-set state (for reordering-sensitive proofs)

For M2's "meet under arbitrary reordering" proof, we do **not** want the channel
abstraction to impose any ordering. Instead the `FrontierAggregator` holds a
`set` of received reports and an action that processes *any* element
non-deterministically:

- The set captures "all messages currently in flight," and FizzBee explores
  every processing order.
- Because the antichain meet is associative and commutative, the *value* state
  collapses identical multisets regardless of arrival order — the state space is
  bounded by the set of distinct report multisets, not by `n!` orderings.

This is the explicit-collections approach from
[FizzBee msg-delivery-guarantees](https://fizzbee.io/design/tutorials/msg-delivery-guarantees/),
chosen precisely because it lets the model checker exploit value-equivalence to
avoid combinatorial blow-up.

#### State-Space Control Tactics (mandatory)

To keep every model checkable in CI, each spec applies the following budget:

1. **Small finite bounds.** `NUM_WORKERS ≤ 3`, `NUM_SHARDS ≤ 3`,
   `NUM_AGGREGATORS ≤ 2`, `MAX_EPOCH ≤ 3`, `MAX_CHECKPOINT ≤ 2`. These suffice to
   exhibit every interleaving class (two-writer race needs 2 workers; meet
   reordering needs 2 shards; epoch monotonicity needs 3 epochs).
2. **Symmetry reduction.** Interchangeable `Shard`/`Aggregator` instances are
   declared symmetric so permutations collapse to one representative.
3. **Bound the actor count.** `options.max_actions` and
   `options.max_concurrent_actions` in the frontmatter cap exploration depth
   ([FizzBee config](https://fizzbee.io/design/tutorials/frontmatter/)); each
   spec documents the minimal values that still cover the target counterexample
   class.
4. **Abstract the payload.** Epochs/checkpoints are small integers; row data is
   never represented. Frontiers are modeled as scalar `source_epoch` integers
   for single-source models and as fixed-length integer vectors only where a
   protocol genuinely needs the antichain (M2 multi-source meet).
5. **`atomic` the non-interesting steps.** Any sub-step whose interleaving
   cannot affect a safety/liveness predicate is wrapped in `atomic` so FizzBee
   does not insert a yield point there. Yield points are reserved for the exact
   boundaries the fault model cares about (durable write, network send, lease
   check).

### 2.4 Representing `SimObjectStore` and `SimNetwork` Fault Models

The Phase 0 fault models ([DESIGN.md §17.4](DESIGN.md),
[§17.8](DESIGN.md)) are reproduced in FizzBee so that the *design-level* fault
coverage matches the *implementation-level* `SimRuntime` coverage one-to-one.
The mapping is direct because FizzBee injects most of these implicitly.

| `SimRuntime` fault ([DESIGN.md §17.4/§17.8](DESIGN.md)) | FizzBee mechanism | Notes |
|---|---|---|
| Network: delay | Implicit (non-atomic action yield) | Any non-atomic RPC may be arbitrarily delayed. |
| Network: drop | Implicit (`atmost_once` channel / RPC semantics) | Auto-injected message loss. |
| Network: reorder | `unordered` channel **or** explicit message-set (Mechanism B) | Choose per Section 2.3. |
| Network: partition | Implicit | A partition is sustained message loss between a node subset ([FizzBee fault injection](https://fizzbee.io/design/tutorials/fault-injection/)); also modeled explicitly via a `Worker.can_reach_control` flag for M4 self-fencing logic. |
| Network: duplicate | **Explicit** | FizzBee does *not* auto-inject duplication. Modeled with an `atleast_once` channel or a re-send action. Required for M3 exactly-once and M1 idempotency. |
| ObjectStore: delayed visibility | `fire_and_forget` channel + separate "visible" action | Write enqueued, visibility is a later step. |
| ObjectStore: transient error | `oneof` branch returning failure | Caller retries; tests idempotency. |
| ObjectStore: LIST throttling / staleness | Explicit stale-read action on `ObjectStore` | Models [DESIGN.md §17.8](DESIGN.md) gap; relevant to CALM manifest verifiability (M1). |
| ObjectStore: checksum/corruption | **Explicit** (out of scope unless escalated) | Maps to "crash the worker, recover by reassignment" — only modeled if M1 needs it. |
| Process: crash before/during/after durable write | Implicit (thread/process crash at yield points) | The core M1/M3/M4 fault. |
| Process: restart with old manifest | `Worker` re-init reading `Shard`/`ObjectStore` durable state | Stale lease cache is ephemeral, so re-read is forced. |
| Process: fenced writer commit attempt | Explicit `Shard.fence_epoch` check on every commit | The M4 split-brain backstop. |
| Clock/scheduling: delayed timers, reordered wakeups | Implicit (action scheduling non-determinism) | FizzBee explores all action orders. |
| Connector: duplicate batch after retry | Explicit re-send action | M3. |
| Connector: sink commit retry | Implicit (RPC retry loop) + `oneof` failure | M3. |

**`SimObjectStore` role contract.** The `ObjectStore` role exposes
`put(key, value)`, `get(key)`, and `cas(key, expected, value)` (conditional
write, [DESIGN.md §17.8](DESIGN.md): S3 conditional writes are modeled). The
CAS is the formal primitive behind both the SlateDB manifest fence
([DESIGN.md §9.2](DESIGN.md)) and the frontier-publisher lease
([DESIGN.md §3.2](DESIGN.md)). LIST is modeled as a `get` over a key-prefix set
with an optional `oneof` stale-result branch to reproduce the §17.8 gap.

**`SimNetwork` fidelity boundary.** The FizzBee model inherits the same
fidelity caveats as `SimRuntime` ([DESIGN.md §17.8](DESIGN.md)): partial object
writes, Kafka broker-side transaction timeout, and packet fragmentation are
*not* faithfully modeled at the abstract level and remain integration-test
obligations. The FizzBee model documents these as assumptions so a passing
model is never mistaken for a fragmentation/partial-write proof. Where
[DESIGN.md §17.8](DESIGN.md) lists an `[UNMITIGATED]` gap (e.g. Kafka tx
timeout, partial writes), the corresponding FizzBee spec carries a matching
`# ASSUMPTION:` comment so the boundary is explicit on both layers.

---

## 3. Invariant Assertions

Each invariant is stated as a FizzBee predicate using `always` (safety),
`always eventually` (recurrence liveness), `eventually always` (stability), or
`exists` (state-space coverage) semantics
([FizzBee liveness](https://fizzbee.io/design/tutorials/liveness/)). Liveness
properties require `fair` / `fair<strong>` annotations on the actions that must
make progress, and several genuinely non-deterministic-liveness properties
require the `liveness: nondeterministic` model-checker mode
([FizzBee non-deterministic checker](https://fizzbee.io/design/tutorials/liveness/)).

The naming convention is `<Model>-<S|L><n>`: `S` = safety, `L` = liveness.

### 3.1 M1 — CALM Epoch-Commit & `WriteBatch` Atomicity

**Safety**

- **M1-S1 — `WriteBatch` atomicity.** `always`: for every `Shard`, the persisted
  `(committed_epoch, frontier, state_summary)` tuple is internally consistent —
  there is no reachable state where `frontier` reflects epoch `N` but
  `committed_epoch` is `N-1`, or vice versa. The torn intermediate is
  unobservable because the commit is one atomic step on `ObjectStore`.

- **M1-S2 — Per-shard frontier monotonicity.** `always`: a `Shard`'s
  `committed_epoch` never decreases across any action, including post-crash
  recovery re-init. Encodes [DESIGN.md §9.2](DESIGN.md).

- **M1-S3 — CALM cluster-commit monotonicity.** `always`: define
  `cluster_committed = min over contributing shards of committed_epoch`. Once
  `cluster_committed ≥ N` holds in any state, it holds in every successor state.
  Encodes the [DESIGN.md §8.4](DESIGN.md) CALM monotone predicate.

- **M1-S4 — CALM verifiability.** `always`: the value computed by an independent
  observer reading only `ObjectStore` per-shard frontier keys equals the
  `ControlPlane`'s view of `cluster_committed`. The aggregator/coordinator is
  never required to decide commit; the object store is sufficient
  ([DESIGN.md §8.4](DESIGN.md) consequence 1 and 3).

- **M1-S5 — Idempotent replay.** `always`: applying the same epoch's commit
  action twice (crash-replay) yields the same `Shard` state as applying it once.
  Modeled by issuing a duplicate commit and asserting state equality.

**Liveness**

- **M1-L1 — Epoch progress.** `always eventually`: under `fair` source and
  `fair` commit actions, every `Shard` eventually advances `committed_epoch`
  (the system does not deadlock at an epoch boundary). Requires fairness on the
  commit action; a quiet source is modeled with the `max_epoch_ms` ceiling
  abstraction so progress is guaranteed even with no data.

### 3.2 M2 — Asynchronous Frontier Aggregation

**Safety**

- **M2-S1 — Meet correctness (order independence).** `always`: the published
  cluster frontier equals the antichain meet of the latest per-shard frontiers,
  independent of report arrival order. Verified by exploring all reorderings
  (Mechanism B) and asserting the published value equals a serially-computed
  reference held in a ghost variable.

- **M2-S2 — Pessimistic staleness.** `always`:
  `published_frontier ≤ true_cluster_committed`. The aggregate never overshoots;
  it may lag ([DESIGN.md §8.4](DESIGN.md) consequence 3). This is the safety
  backstop that makes stale frontiers safe for GC and window-close.

- **M2-S3 — Single-publisher safety.** `always`: at most one
  `FrontierAggregator` has `is_publisher == True` *and* a valid (unfenced)
  `lease_token` at any state. Even across lease expiry and re-acquisition, two
  processes never both hold a writable lease. Modeled via `ObjectStore.cas` on
  the `frontier/leader` key with a fencing token
  ([DESIGN.md §3.2](DESIGN.md)).

- **M2-S4 — Stale-write rejection (synchronous flush).** `always`: a
  newly-elected publisher never publishes a committed-frontier value lower than
  one a fenced predecessor already durably flushed. Encodes the `sync: true`
  requirement ([DESIGN.md §3.2](DESIGN.md)); a fenced predecessor's un-flushed
  write is modeled as never having occurred, and a flushed write is always
  visible to the successor's read.

**Liveness**

- **M2-L1 — Publication progress.** `always eventually`: under a `fair<strong>`
  publish action and `fair` lease acquisition, the published cluster frontier
  eventually reflects the true cluster-committed epoch (staleness is bounded in
  the sense that it does not grow forever). Because leader election under
  partition is genuinely non-deterministic-liveness, this property is checked in
  `liveness: nondeterministic` mode
  ([FizzBee non-deterministic checker](https://fizzbee.io/design/tutorials/liveness/)).

- **M2-L2 — Failover progress.** `always eventually`: if the current publisher
  crashes or is partitioned, some follower eventually acquires the lease and
  resumes publishing. Requires `fair` acquisition attempts; the FLP boundary is
  handled by the non-deterministic checker.

### 3.3 M3 — 2PC Exactly-Once Sinks

**Safety**

- **M3-S1 — No duplicate delivery.** `always`: for every epoch, the
  `ExternalSystem.delivered_epochs` multiset contains each committed epoch *at
  most once*, across every crash interleaving and every duplicate-message
  injection.

- **M3-S2 — No lost delivery (conditional).** `always`: for every cluster
  checkpoint that is durably committed, every output epoch `≤` the checkpoint is
  *eventually* present in `delivered_epochs`. Stated as a safety invariant over
  the post-recovery terminal state (combined with M3-L1 for the progress half).

- **M3-S3 — Checkpoint-coupled commit.** `always`: a sink epoch transitions to
  `committed` only if its cluster checkpoint is already `committed` in
  `ControlPlane.checkpoint_index`. No output is externally visible before its
  checkpoint is durable. At the runtime boundary, the verified adapter
  (`CoupledBatchDescriptor` / `CoupledTransactionBuilder`) mechanically derives
  coupled mutations (operator state, view output, source checkpoint marker, and
  frontier advancement) from batch key inspection before invoking the verified
  `coupled_commit_is_durable` decision kernel.

- **M3-S4 — Recovery dispatch idempotency.** `always`: for each
  `SinkIdempotencyProfile`, replaying the recovery action from any crash point
  (pre-`pre_commit`, between, during `commit`) leaves `delivered_epochs`
  identical to a non-faulty run. Three sub-models, one per profile
  ([DESIGN.md §11.4](DESIGN.md)):
  - `NativeIdempotent`: direct re-commit is a no-op if already committed.
  - `FencingTokenRequired`: re-commit with the same token is a no-op.
  - `CheckBeforeCommit`: query-then-act observes committed-vs-aborted and
    re-runs `pre_commit → commit` only on broker abort, never double-delivering.

Kafka recovery refines `CheckBeforeCommit` with an unknown lookup outcome
(#121). Consumer setup failures, poll failures, timeouts, and transactions not
yet stable through the captured high watermark return retryable `RS-4030`.
Recovery preserves the pending handle and delivery/staging bookkeeping and
does not publish while that outcome is unknown. Confirmed absence requires a
complete `read_committed` scan of every partition stable through its captured
`read_uncommitted` high watermark before scanning; confirmed presence resolves
the delivered epoch and clears staging. The model abstracts lookup as known:
unknown retries correspond to taking no recovery action, and progress assumes
lookup eventually becomes available. The broker fault schedule and lookup
error taxonomy are checked by the concrete tests mapped in §3.6.

**Liveness**

- **M3-L1 — Delivery progress.** `always eventually`: under `fair` commit and
  `fair` recovery actions, every committed-checkpoint output epoch eventually
  reaches `delivered_epochs`. Pairs with M3-S2 to give exactly-once (S1 = at most
  once, L1 + S2 = at least once).

### 3.4 M4 — Self-Fencing & Lease Transitions

**Safety**

- **M4-S1 — Single-writer (no split-brain).** `always`: no two distinct
  `Worker`s ever both succeed a commit to the same `Shard`. The `Shard`'s
  `fence_epoch` rejects any writer whose acquired fence is below the current one
  ([DESIGN.md §9.2](DESIGN.md)). This invariant must survive the
  partitioned-but-alive worker racing the new owner.

- **M4-S2 — Self-fence precedence.** `always`: if a `Worker` has
  `can_reach_control == False` for the modeled `self_fence_after` step count, it
  transitions to `terminated` and performs no further commits. Encodes
  [DESIGN.md §11.6](DESIGN.md). The timing inequality
  `dead_after < self_fence_after < 2 × shard_recovery_budget` is encoded as a
  logical ordering of the failure-detector mark and the self-fence step, and the
  invariant asserts the partitioned worker self-fences no later than the new
  owner's first commit.

- **M4-S3 — Lease uniqueness.** `always`: each `Shard` has at most one
  `Worker` holding its lease in `ControlPlane.leases` at any state.

- **M4-S4 — Object-store-only partition blocks, not fences.** `always`: a
  `Worker` that can reach `ControlPlane` but not `ObjectStore` enters `BLOCKED`
  and never commits, but is *not* marked dead (heartbeats still arrive). Encodes
  [DESIGN.md §11.6](DESIGN.md) object-store-only partition.

**Liveness**

- **M4-L1 — Recovery progress.** `always eventually`: after any single-worker
  crash or partition, every orphaned `Shard` is eventually re-leased to a live
  `Worker` that resumes committing epochs. Requires `fair` lease-grant and
  `fair<strong>` worker-register actions; checked in `liveness: nondeterministic`
  mode because failover timing is non-deterministic.

- **M4-L2 — No permanent block under transient outage.** `eventually always`:
  once the modeled object-store outage clears, a `BLOCKED` worker eventually
  resumes and remains able to commit (stability). Encodes
  [DESIGN.md §11.7](DESIGN.md) brownout recovery.

### 3.5 M5 — Cold-Tier Exactly-Once Sink

**Safety**

- **M5-S1 — No duplicate final output.** `always`: for every epoch, the
  `ExternalObjectStore.final` set contains that epoch at most once (set
  semantics), and a durable `Committed` sink state always agrees with the
  object store's `final` membership for that epoch.

- **M5-S2 — No data loss.** `always`: if the sink's ephemeral phase reports
  `Committed` for an epoch, the final prefix for that epoch must actually
  exist in the object store — the commit was not lost between the rename
  finishing and the durable state being observed.

- **M5-S3 — Manifest-pointer atomicity.** `always`: the final-prefix pointer
  is never observed in a partially-written state by anything relying on it as
  committed. An epoch cannot be simultaneously `final_partial` (truncated,
  mid-rename) and `final` (complete), and neither the durable nor ephemeral
  `Committed` sink state may ever point at an epoch that is still
  `final_partial`. Models the real S3/MinIO rename-is-not-atomic hazard
  ([DESIGN.md §17.8 gap 1](DESIGN.md)).

**Liveness**

- **M5-L1 — Committed-epoch progress.** `always eventually`: under `fair`
  commit, recovery, and cleanup actions, every epoch that reaches
  `cluster_committed` is eventually finalized at the object store's final
  prefix, even after a crash mid-rename leaves an orphaned partial object
  that must be scan-and-delete cleaned up (never SlateDB range deletion)
  before the rename can be retried.

**Coverage**

- **COV-M5**: `exists` a state where the sink crashes mid-rename (a partial
  object is briefly visible at the final prefix) and recovery cleans it up
  via scan-and-delete before completing the commit.

Spec: [`formal/m5_cold_tier_sink.fizz`](formal/m5_cold_tier_sink.fizz). This is
the binding v0.18 FizzBee model-check gate for the cold-tier exactly-once
commit protocol, required before v0.44's Iceberg/Delta-specific sinks reuse
the same protocol.

### 3.8 M7 — Control-Plane Raft Leader Election

**Safety**

- **M7-S1 — No dual leader per term.** `always`: at most one `ControlNode` has
  `node_role == "leader"` for any given Raft term — the majority-vote-once
  rule (a voter grants at most one vote per term) makes two nodes reaching
  majority in the *same* term unreachable. Two nodes may transiently each
  believe themselves leader across *different* terms (the deposed leader has
  not yet learned of the new term); that is expected and is exactly what
  M7-S2/M7-S3's write-time CAS fences against.

- **M7-S2 — Leader-only write gating.** `always`: a lease grant /
  workload-catalog write / shard-assignment write is only ever attributed, in
  the ObjectStore's per-term acceptance ledger, to the node that was actually
  elected leader for that term — checked as a genuine cross-action comparison
  between state written by `FinishWrite` and state written by the unrelated
  `BecomeLeader` action (see the spec's own header comments for the tautology
  this replaced and the mutation test that validated the fix).

- **M7-S3 — Composed shard-fence fencing.** `always`: the shard-fence write
  (`is_shard_fence_write`), whose real-implementation token is derived from
  `(raft_term, control_leader_id)`, is only ever attributed to the term's
  actual elected leader, using the identical cross-action check as M7-S2 over
  a shard-fence-specific ledger. Because both write families share one CAS
  pair, at most one write of either family can ever be the currently accepted
  one — no split-brain shard grant is representable.

**Liveness**

- **M7-L1 — Leader eventually exists.** `always eventually`, `liveness:
  nondeterministic` per M2-L2/M4-L1 precedent: after any leader crash, some
  `ControlNode` eventually becomes leader again and can resume accepting
  writes. Required `fair` election/vote/become-leader actions plus two
  genuine liveness bugs found and fixed while tuning to CI-fast bounds (a
  bystander follower re-using an already-contested term after a crash, and a
  spurious re-election racing a healthy leader) — see the spec's header
  comments for both.

**Coverage**

- **COV-M7**: `exists` a state where the leader crashes mid-term, a new
  leader is elected at a higher term, and the stale (deposed) leader's
  in-flight lease/catalog/shard-assignment write **and** its shard-fence
  write are both rejected.

Spec: [`formal/m7_control_plane_ha.fizz`](formal/m7_control_plane_ha.fizz).
This is the binding v0.18 FizzBee model-check gate for the 3-node
control-plane Raft leader-election protocol, required before v0.45.2's
`rockstream-control` Raft implementation (S1–S3) was written — the model
reached a green CI-fast result (~5s, comparable to M4's own ~6.6s baseline)
after five iterative state-space/liveness fixes, documented in the spec's own
header comments and in `formal/findings.md`.

### 3.9 M8 — Independent Scoped Frontier Progress

**Safety**

- **M8-S1 — Scope-local meet safety.** `always`: each published scope frontier
  is bounded by the meet of that scope's active members. Reports from another
  dependency graph cannot advance it.

**Liveness**

- **M8-L1 — Healthy-scope progress.** `always eventually`: a healthy scope
  reaches its complete frontier under fair member-report and publication
  actions while a separate scope remains stalled.

**Coverage**

- **COV-M8**: `exists` a state where the healthy scope reaches `MAX_EPOCH` while
  the stalled scope remains at zero.

Spec: [`formal/m8_scoped_frontier.fizz`](formal/m8_scoped_frontier.fizz). It
models the safety boundary added by the bounded scoped-frontier registry; it
does not model catalog-derived membership, query visibility, or cloud failure
domains.

**M7 persisted-authority startup boundary (issue #104).** The M7 Raft
model assumes a running node has first restored its durable
`(current_term, voted_for)` pair. A never-before-created state object is
initialized to exactly `(0, None)`. On restart, existing valid bytes (for
example, term 7 and vote A) must be restored without modifying authority.
Malformed JSON, permission errors, transient object GET errors, and errors
while reading an object body are **not** equivalent to absence: the real
`RaftPersistentStore::load` returns an `RS-0003` storage/corruption error
and `spawn_raft_node` aborts before opening a peer listener or spawning the
election driver. Every failed startup leaves the persisted bytes untouched
and emits no vote grants or leadership events. These storage-read failures
are a *precondition failure outside the running-node election state space*,
not an M7 leader-election transition; the M7-S1/M7-S2/M7-S3 and M7-L1
assertions remain unchanged for nodes that successfully start. The
independent round-trip, fault-injected startup, side-effect, byte-preservation,
and absent-state cases are exercised by
`crates/rockstream-control/tests/raft_state_durability_tests.rs`.

**M7 persisted-authority write ordering (issue #105).** An accepted
`RequestVote`, an observed higher-term `Heartbeat`, or a local election
must publish the corresponding `(current_term, voted_for)` to durable storage
*before* acknowledging the RPC or using its new election authority. The M7
logical actions assume that a completed term/vote change is durably ordered;
the implementation closes the gap between that model boundary and real
unconditional object-store PUTs by taking one per-node asynchronous
`RaftPersistentStore::transition_lock` across both the in-memory transition
and the subsequent PUT. This covers inbound vote and heartbeat handlers,
the election self-vote, and higher-term step-down after outbound vote or
heartbeat RPCs; the lock is **not** held while awaiting peer RPCs. A higher
term's write cannot overtake a still-in-flight lower-term write, nor can a
dependent acknowledgement precede its own successful PUT. Unlike conditional
writes or an external transaction coordinator, this local lock only orders
writers sharing one `RaftPersistentStore` instance; it does not claim
cross-process compare-and-swap semantics.

The production-boundary regression tests in
`crates/rockstream-control/src/raft/persistence_ordering_tests.rs`
explicitly park a term-7 ObjectStore PUT while polling concurrent higher-term
vote, heartbeat, and election paths, then release that write. They compare
the complete ordered write transcript, term-8 recovered vote B (or the
scenario-specific empty vote), and the exact rejection of a subsequent
term-8 candidate on the restarted TCP peer listener. These tests cover the
real async storage interleavings excluded from the abstract M7 transition
model; no new FizzBee transition or invariant is asserted.

### 3.6 Cross-Cutting Coverage Assertions

Management listener setup binds the requested address before clients use it.
When an ephemeral port is requested, integration tests read the bound endpoint
from `ControlServiceHandle::management_addr` before sending requests. This is
address discovery only; it adds no coordination transition or invariant to
M1–M7.

PR #443 (issue #403) adds workload-scoped observations of committed routing
and automatic movement decisions. A `RoutingEpochCommitted` message carries
the generation, epoch and bounded diagnostic summary only after the existing
durable routing completion; heavy-key identifiers are hashed. The control
handler retains a bounded recent history (32 events and 256 KiB per workload)
and attempts to append committed decisions to the audit. The delegated
`ReadAdaptiveDiagnostics` request uses the same view-read scope as operator
statistics; the runtime client checks the returned workload identity.
The history is observational, not a source of lease ownership or commit
authority, and empty history after restart does not imply no prior decisions.

Periodic recovery scans only nonterminal `OperationKind::MigrateShard` records
with a durable `automatic: true` request; it ignores other operation kinds, so
drain operations cannot be routed through migration recovery.

The idle-drain retry in `AutomaticRebalanceRuntime::finish_drains` resumes a
durable pending/waiting idle migration by its existing operation ID and
target, only when no other nonterminal migration exists. It delegates to the
existing fenced migration executor; it does not introduce a new ownership
transition or relax the durable anchor barrier. The service regression
`explicit_drain_proposes_unused_leases_and_retries_failed_idle_moves`
exercises the retry through the scheduler, including repeated polls while
the donor is unavailable. These changes refine the implementation boundary
of M4/M6; the existing models do not represent diagnostic history, audit
delivery, or scheduling retry cadence. No new formal guarantee is claimed.

`crates/rockstream-gateway/tests/explain_analyze_opstats_tests.rs` checks
per-view and per-operator statistics alongside the matching adaptive history
and explicit empty-history output.
`crates/rockstream-cli/tests/automatic_skew_process_tests.rs` exercises exact
oracle results, signed retractions, crash replay, non-admitted fallback,
release p99, and real MinIO 2→4→2 membership changes. CPU distribution,
cache-hit rates after live cutover, and transient-load hysteresis under the
real process workload still need separate operational evidence.


PR #455 (issue #303) changes only malformed control-message diagnostics in
`crates/rockstream-runtime/src/client.rs`: the read loop still skips invalid
lines, while logs retain the error code, decoder error, and byte length without
the raw message. `client::data_plane_tests::invalid_control_message_log_has_exact_redacted_output`
asserts the complete log record. No coordinator or worker state transitions
change, so the existing model assumptions remain unchanged.

PR #544 (issue #303) also requires a delegated actor assertion's signed policy
revision to match the current persisted principal revision before checking its
grants. Stale assertions are denied and durably audited; this authorization
check does not change coordinator, worker, lease, or epoch transitions, so
M1–M7 do not model it. The release-process regression
`delegated_actor_policy_is_rechecked_by_release_control_process` checks a
previously allowed assertion after a grant revision change and verifies the
denial audit and principal state after restart.

PR #596 (issue #304) assigns the registered `RS-2427` capacity classification
to existing secret-store and worker-cache limit failures, and logs the
secret-manager error's registered code. The boundary, exact-output, and
`error_codes_match_secret_manager_error_kinds` regressions cover those
diagnostics. Admission, cache accounting, rotation ordering, ownership, and
durable writes are unchanged, so M1–M7 model transitions are unchanged.

PR #477 (issue #302) adds management creation of scoped service principals.
The request requires cluster grant-management authority, the reviewed grantor
revision, and a canonical UUID bound to the request fingerprint; the durable
catalog records the new principal with its success audit records.
`service_principal_creation_is_revision_checked_idempotent_and_audited` checks
stale revisions, exact principal and audit contents, replay, changed-request
rejection, and operator denial. This management path does not change the
coordinator, worker, lease, or epoch transitions modeled by M1–M7.

PR #479 (issue #302) adds revision-checked service-principal deletion through
the management API. A canonical request UUID binds the reviewed target and
grantor revisions, deployment, and verified certificate identity; the durable
catalog records the removal with its grant-change and completion audit events.
`principal_deletion_is_revision_checked_idempotent_and_audited` checks stale
revisions, last-administrator protection, operator denial, exact audit
contents, concurrent and replayed requests, changed-request rejection, and
replay after reopening the catalog. The release-process test
`service_principal_deletion_survives_release_process_restart` also kills and
restarts the control process between creation, deletion, and exact replay, then
checks that replay leaves the complete deletion-correlated audit records
unchanged. This security-catalog mutation does not change the coordinator,
worker, lease, or epoch transitions modeled by M1–M7.

The authorized `SHOW SECRETS` metadata projection exposes the existing secret
version and sorted, deduplicated source/sink consumer references. It reads
durable metadata without changing secret writes, credential resolution,
rotation-operation transitions, or epoch coordination. The
`administrator_can_manage_secret_and_read_only_its_metadata` and
`secret_literal_is_absent_from_audit_and_metadata_artifacts` regressions check
the public result shape, value redaction, and durable reference listing. This
read-only projection adds no M1–M7 state transition; end-to-end rotation-status
evidence remains open under V073-05.

The legacy ACL documentation clarification records that `AclStore` is
in-memory and has no catalog reader or writer. It changes no coordinator,
worker, lease, or epoch state transition and adds no formal guarantee.

PR #420 (issue #400) completes the direct distributed execution path across
`rockstream-control`, `rockstream-runtime`, `rockstream-storage`, and
`rockstream-sql`. Control-plane `GetWorkloadTopology` exposes a versioned
`WorkloadTopologySnapshot` (`topology_epoch`, routing columns, schemas, shard
placements, and worker endpoints) so `DataPlaneClient` partitions rows and
native `ArrowZSet` batches client-side and streams Arrow IPC `ShuffleFrame`s
directly to shard owners over `ShuffleClientPool` without routing row payloads
through `ControlService`. `ConnectorLeaseManager` enforces single-owner
connector leases (`RS-1701` / `RS-1702`) across gateway replicas.
`ShardManager::allocate_shard_ids` and `PlacementAlgorithm::assign_shards`
decouple logical shard counts from worker counts without `workload_id * 16`
collisions. On the worker hot path, synchronous per-frame `FenceWrite` RPCs are
replaced by local lease checks plus durable storage-boundary monotonic lease
fencing (`ShardDb::fence_lease_token` / `ShardDb::verify_lease_token`,
`RS-1702`), allowing active direct ingestion to continue across control-node
restarts while rejecting stale-lease writers without mutating committed state.
Workload deployment also wires bounded application `ExchangeInlet` channels
into each CLI worker's shared `ExchangeRegistry`.

The corresponding implementation checks are
`crates/rockstream-control/tests/direct_distributed_execution_400_tests.rs`
(R1–R6 end-to-end: zero control row payloads, worker exchange inlets,
single-owner connector leases, distributed SQL planning & `EXPLAIN
INCREMENTAL`, control-outage ingestion continuity, storage-boundary
stale-lease fencing, >16-shard collision-free allocation, and stale-topology
redirect), `crates/rockstream-runtime/tests/worker_heartbeat_and_lease_tests.rs`
(listener teardown and lease reassignment), and
`crates/rockstream-cli/tests/r1_real_worker_data_plane_tests.rs` (real CLI
worker process recovery and dispatch failure boundaries). These extend the
existing M4 lease fencing and M5/M7 topology assumptions; they are
implementation-level assertions rather than new FizzBee model transitions.

PR #412 (issue #401) separates shared-object-store read serving and LSM
compaction from stateful incremental-view-maintenance workers. Control-plane
`DiscoverShards` exposes each current lease owner, token, object-store prefix,
and the committed frontier to stateless gateways and dedicated compactors.
The gateway opens managed-checkpoint SlateDB readers against discovered shard
stores, refreshes the serving frontier from committed snapshots, and rejects
queries that cannot satisfy an explicitly requested freshness epoch within a
bounded wait. Admission limits bound queued and active reads, memory estimates,
and estimated scanned rows independently of ingestion. In remote-compaction
mode, workers avoid scheduling inline compaction; the compactor role discovers
and compacts the same shard stores. Managed checkpoints and
`CompactionHorizonGuard` are intended to retain SST state needed by serving
readers, historical queries, backups, and replay dependencies.

The corresponding implementation checks are
`crates/rockstream-gateway/tests/stateless_serving_tests.rs` (bootstrap,
frontier freshness, overload, and retention),
`crates/rockstream-storage/tests/disaggregated_compaction_tests.rs`
(compaction debt and horizon safeguards),
`crates/rockstream-cli/tests/compactor_and_gateway_role_tests.rs` (role
selection and standalone fallback), and
`crates/rockstream-sim/tests/storage_pressure_admission_tests.rs` (pressure
behavior). They complement the existing M4 lease fencing and M1/M3 committed
epoch assumptions; none of M1–M7 currently models asynchronous manifest
visibility, reader checkpoint renewal, compactor crashes, or SST garbage
collection. The cited tests are implementation-level assertions, not a
formal proof that arbitrary reader lag or object-store outages remain safe.

Issue #321 applies M1-S1 to the local SQL path by placing base rows,
compiled-view output, operator checkpoints, and the shard frontier in one
write batch. A failed or interrupted commit must restore in-memory operator
state before later queries or writes proceed. The pgwire durability tests check
failure, retry, and restart with exact base and view rows; cancellation tests
exercise the recovery gate. M1 abstracts the batch and does not model compiled
operators, gateway cancellation, source shuffle ownership, or management
authentication. Those boundaries require separate qualification.

The gateway records pending source dispatch in the base-row batch and clears it
after all source requests complete; reads and subsequent writes fail if a
gateway restarts with that record. Distributed reads also fail when snapshots
do not contain worker output, rather than report an empty result. The owned
shuffle path records a source epoch on its anchor before dispatch and
clears that record only after all target shards report committed execution.
The process regression stops the gateway with a source request outstanding and
checks the exact input and post-restart failure.
Worker execution records distinguish matching committed replays from conflicting
input. Distributed view reads fail while execution is incomplete or requires
recovery. The coordinator, gateway, and runtime tests cover ordering, failure,
restart, closed-inlet delivery, and exact replay. M1 does not model the journal or the
transport-to-worker handoff; the bare credit-only transport and independent-host
recovery remain unqualified by these tests.

Issue #303's #309 slice binds control-worker registration to the authenticated
certificate identity. `control_worker_mtls_tests.rs` covers missing, expired,
and untrusted certificates, identity mismatch, and role-only rejection; the
role-only case checks that registration leaves the catalog empty and emits the
exact denial audit event. `identity.rs::tests::node_identity_worker_matching`
checks worker-ID matching, and
`cli/src/lib.rs::tests::default_start_requires_internal_mtls_before_storage_creation`
checks that default startup rejects plaintext before creating storage. The
#359 integration also adds versioned RS256 gateway actor assertions bound to a
60-second expiry, deployment and audience, action and scope, request digest,
persisted principal revision, and scoped secret-use allowance. Control verifies
the assertion and rereads the durable principal policy before applying the
operation. `oidc_release_process_tests.rs` covers policy recheck, delegated SQL,
and delegated secret use in release processes; `internal_mtls_tests.rs` covers
current-policy intersection and scoped grants. These authorization transitions
are not represented by M1–M7, so the concrete tests are not formal proof.

Issue #305 exposes durable security-audit record count, encoded bytes, capacity,
and write degradation as operational metrics. These are observations of the
existing audit commit and recovery outcomes; they add no M1–M7 transition or
authorization rule. `security_audit_metrics_tests.rs::durable_audit_metrics_follow_commit_and_restart`
and `security_audit_health_tests.rs::audit_storage_degradation_is_visible_without_failing_ready_health`
check the metric and health surfaces.

PR #445 (issue #305) adds the management `ListSecurityAuditRecords` endpoint
over the existing durable audit catalog. The handler authorizes
`SecurityAuditRead` for the requested `AuditRange` and policy revision, binds
page tokens to that range, and returns bounded versioned-JSON pages. Its
authorization-denial audit append changes no M1–M7 coordination transition.
`management.rs::security_audit_history_is_range_authorized_and_paginated`
checks exact page records, range-bound token rejection, denial status, and the
normalized denial audit record. This management-query evidence does not
qualify audit retention, storage-full recovery, or the complete v0.73 audit
contract.

Issue #304 wires `sasl_plain` references into SQL Kafka sinks. Resolution checks
the durable consumer grant and secret version; a replacement transactional
producer is initialized only between sink transactions, before the next view
delivery. This reuses M3's fencing and durable checkpoint rules without adding
a sink-state transition. The Docker release test
`kafka_sasl_secret_rotation_preserves_multiview_checkpoints_and_other_consumers`
checks pending rows across live rotation, old-credential revocation, exact sink
results, transaction sequence, and restart recovery. M3 abstracts secret
authorization and version lookup, so this release test is the concrete evidence
for that boundary; the remaining #304 policy and bounded-resource criteria stay
open.

The worker audit append handoff bounds pending acknowledgements by the worker
message-channel capacity, matches replies to registered request IDs, and clears
waiters after acknowledgement, enqueue failure, timeout, cancellation, or
transport shutdown. Only a successful durable acknowledgement lets the append
return success; capacity exhaustion and other failed outcomes fail closed. The
runtime tests check the pending/capacity metrics, saturation, and capacity
recovery after cancellation and acknowledgement. M1–M7 do not model this waiter
map or channel state, so this is implementation evidence rather than formal
proof of the append transport or the durable audit store.

`runtime/src/exchange` now provides a worker mTLS listener and client pool.
`shuffle_mtls_tests.rs` covers invalid peer credentials, worker identity and
source-shard authorization, audited denial without inlet delivery, and active
stream continuity while both certificate generations are trusted. Worker
startup starts the listener, but production does not register `ExchangeInlet`s
or connect them to compiled pipelines; application result delivery remains
incomplete. The release-process test covers worker-stream continuity for this
path. `ExchangeStream` now returns `UNIMPLEMENTED` after identity and protocol
validation because it has no execution path; `ShuffleStream` is the handler
that dispatches to registered inlets. This prevents a successful acknowledgment
for undelivered data, but does not complete production pipeline wiring. M1–M7
do not model this protocol, so these tests are implementation evidence, not
formal proof.

Issue #203 replaces the public `aws_kms` provider's ARN/region-derived local
encryption with signed KMS `Encrypt` and `Decrypt` requests. Both operations
must send the configured `KeyId`; denied, unavailable, and wrong-key operations
must fail with `RS-2422` without local fallback. This external authorization
boundary changes no M1–M7 coordination transition or invariant, so its concrete
protocol obligations are covered by implementation tests rather than a FizzBee
cryptography or IAM model.

`crates/rockstream-control/tests/aws_kms_tests.rs` checks independently supplied
key/ciphertext outputs, full request bodies and SigV4 signatures, denial,
unavailability, wrong-key rejection, malformed responses, redirects, and invalid
credential headers. `secrets_kek_conformance_tests.rs` verifies complete secret
identity, type, metadata and credential maps across env/KMS/env rewrapping,
including an untouched second secret and encrypted-artifact scans. The existing
`secrets_lifecycle_tests.rs` and `secrets_redaction_tests.rs` cover env-backed
persistence, lifecycle and audit redaction. Local protocol fixtures do not prove
AWS authorization enforcement: `real_kms_enforces_key_and_principal_permissions`
requires scoped live AWS fixtures and remains explicitly ignored and recorded
as unexecuted in `scripts/ci-test-matrix.json` until those fixtures are supplied.

Issue #279 fences `ReportShardFrontier` by the current worker assignment and
lease token. M4-S5 records this authorization invariant; the real-process test
`stale_worker_write_and_frontier_report_are_rejected_after_reassignment`
checks the delayed former owner's exact `RS-8004` response, confirms its source
ACK is not attempted, and observes the new owner commit through frontier 5.
The token-only model does not represent the numeric report value, Kafka group
behavior, or the wire response; those details remain in the real-cluster evidence.

PR #367 preserves the empty-snapshot lease-token initialization boundary:
`ShardManagerSnapshot::default()` starts `next_token` at 1, and the first lease
after restoring that snapshot must be nonzero. The Rust regression
`restoring_empty_snapshot_keeps_first_lease_token_nonzero` checks it. M4 models
token equality and authorization, not numeric token allocation, so this fix does
not add a coordination transition.

Issue #202 preserves secret readability across failed or interrupted KEK
rotation in `crates/rockstream-control`. Rotation excludes secret reads and
mutations, stages every rewrapped envelope, and publishes one atomic SlateDB
batch or in-memory catalog replacement. Staging failures leave stored envelopes
unchanged. Submitted writes retain their synchronization guards after caller
cancellation, and rotation acknowledges success only after durable storage
completes. Both providers remain available around ambiguous commits; restart
recovery uses `RetainedKekProvider` and retries with the replacement provider.
These local synchronization, encryption-provider, and storage-I/O guarantees
are outside the M1–M7 FizzBee state machines and rely on SlateDB atomicity and
durability as described in ADR 0006. Runtime assertions live in
`crates/rockstream-control/tests/secrets_rotation_failure_tests.rs`:
`failed_second_wrap_preserves_every_secret_and_allows_retry` compares complete
same-named secrets across namespaces and verifies unchanged catalog bytes after
staging failure; `submitted_rotation_survives_cancellation_and_wal_errors`
checks cancellation, WAL faults, exact reopened envelopes, and complete payloads
after retained-key recovery. The suite also covers concurrent operations,
successful rotation, legacy mixed generations, and catalog/audit redaction.
These tests do not claim live KMS or abrupt process-termination qualification.

Issue #304 persists source/sink secret bindings in `SecretMetadata.source_refs`
and retains sink bindings in `CatalogSinkEntry.secret_name`. Source/sink DDL
adds and removes those references; `DROP SECRET` combines persisted and cached
references and rejects deletion with `RS-2426` while a binding remains. The
gateway pgoutput worker rechecks the durable secret version at transaction
boundaries, resolves a changed value under the consumer's current grant, and
reconnects only after the epoch result, source checkpoint, and slot ACK commit.
The worker process and committed result state remain in place. The Docker-backed
`pgoutput_secret_rotation_keeps_release_worker_alive_and_recovers_results`
release-process test rotates credentials with an upstream transaction pending,
checks the complete result multiset including duplicate and NULL rows, drops the
committed rotation response, and retries with the same client-visible
`rockstream.idempotency_key`; reuse of that key for a different request is
rejected. It verifies the post-rotation checkpoint, redacted `SHOW SECRETS`,
and complete results after gateway restart. The control-store
`secret_rotation_reconciles_a_committed_audit_after_restart` test separately
checks operation and audit recovery. The Docker release-process test
`kafka_sasl_secret_rotation_preserves_multiview_checkpoints_and_other_consumers`
now covers the SQL-wired Kafka source and sink path: two maintained views share
a three-partition source, another consumer remains on an unaffected secret, and
pending records cross two credential transitions. It compares complete view
results and broker-read sink records through credential revocation, an
idempotent lost-response retry, and gateway restarts; it also verifies durable
`secret://` bindings and rotation-audit redaction. This closes the prior
connector-route evidence gap, while #304's broader authorization, bounded-cache,
cancellation/expiry, KEK, and compatibility criteria remain open. The
`test_secret_references_survive_store_reopen` regression in
`crates/rockstream-control/tests/secrets_lifecycle_tests.rs` verifies that a
reopened store retains the reference and continues to reject secret deletion.
The `sink_secret_reference_blocks_secret_drop_until_sink_drop` regression in
`crates/rockstream-gateway/src/server.rs` verifies that a sink binding blocks
deletion until `DROP SINK` removes it.

PR #450 adds a 1 MiB serialized worker-secret payload cap and a per-worker cache
cap of 1,024 entries and 64 MiB across active and pending generations.
`secrets_lifecycle_tests.rs::worker_secret_payload_limit_accepts_exact_bound_and_rejects_overflow`
and `worker_secret_resolution_tests.rs::worker_accepts_maximum_payload_and_rejects_one_byte_over`
check exact-bound and overflow rejection without changing the stored secret or
retained-byte metric. `worker_secret_resolution_tests.rs::worker_resolves_exact_payload_in_memory_and_rejects_wrong_identity`
checks active/pending promotion, and
`runtime/src/secrets.rs::cache_byte_admission_counts_active_and_pending_generations`
checks cache byte-accounting arithmetic, and
`runtime/src/secrets.rs::expired_cache_entry_does_not_block_replacement_admission`
verifies that an expired active payload releases its recorded bytes before a
fresh token is admitted. The worker now publishes aggregate
`worker_secret_cache_entries` and `worker_secret_cache_bytes` gauges without
secret labels. `crates/rockstream-types/src/metrics.rs::worker_secret_cache_fill_metrics_aggregate_manager_replacements`
asserts their exact aggregate output, and
`crates/rockstream-cli/tests/oidc_release_process_tests.rs::delegated_worker_secret_rechecks_actor_scope_in_release_control_process`
uses a standalone worker process to observe empty fill after denial, exact
authorized entry/byte fill, and empty fill after periodic denial. This adds
process-level visibility and refresh evidence without changing an M1–M7
coordination transition. The runtime test
`secrets.rs::entry_limit_accepts_exact_fill_and_rejects_overflow_without_eviction`
asserts exact 1,024-entry admission, the full `RS-3601` overflow error, and
preservation of the admitted cache entry. The formal models still do not represent cache bytes,
token admission, or refresh timers. It remains partial #304 R4 evidence, not
release-process cache-pressure, cancellation/expiry recovery, or complete
secret-rotation qualification.

Issue #306 keeps release support artifacts sanitized and addresses downloads by
opaque artifact ID bound to the authenticated principal and scope. The release
tests compare the complete generated JSON, verify operator-only artifact access
and denied backup creation, and cover same-key recovery across processes,
durable operation/audit recovery after process exit, cancellation races, and
expired-artifact denial and cleanup after restart. The enforced profile is
10 MiB per artifact, 100 MiB and 2,048 retained artifacts per deployment, and
10 minutes of availability; a full bound rejects new artifacts without
eviction. MinIO tests cover shared cross-process budget and request contention.
These are focused implementation and release-process checks; broader sustained
pressure qualification and assembled #307 evidence remain outstanding.
For supported artifact stores, startup removes expired artifacts before the
management listener binds; the control listener binds after management startup
returns. If cleanup reports `StorageUnavailable`, startup waits one second and
retries once with a fresh timestamp; a second failure aborts
startup before either listener binds. `startup_artifact_cleanup_retries_transient_listing_failure`
checks recovery, while `artifact_cleanup_fails_closed_when_prefix_listing_is_unavailable`
checks persistent failure. This changes readiness ordering without adding a
distributed state transition.

The v0.73 principal, grant, and audit changes persist reviewed policy revisions
with their mutation audit records through the durable catalog. The
`catalog_security_policy_tests.rs` suite checks exact principal and audit
recovery through log replay, snapshot recovery, and reopen, along with one-time
audited bootstrap, stale-revision rejection, last-administrator protection,
and self-grant denial. `authorization.rs` tests the preset and scoped-grant
boundaries. The M1–M7 models do not represent principal policy or audit-retention
state; this change adds no worker, epoch, lease, or sink transition. Release
endpoint, concurrency, and bounded-retention qualification remains separate
evidence.

Issue #306 adds the management support-artifact lifecycle. The durable operation
record binds the client idempotency key to one generation; its reservation and
payload are persisted before terminal success, and the completion audit must be
appended before success or artifact bytes are returned. Restart reconciliation
reuses that operation and pending audit, while bounded cleanup removes expired
artifacts. If completion loses a transition race to failure or cancellation, the
request removes its late artifact write; storage-generation checks preserve a
concurrent replacement. Terminal state and its pending completion audit are
persisted atomically; retries flush pending audit before returning an artifact.
`support_artifact_reconciles_durable_boundaries_after_process_exit`,
`support_artifact_completion_audit_failure_preserves_result_across_processes`,
and `support_artifact_runs_in_release_process_and_recovers_after_restart` check
the complete operation, audit, and artifact state across crash and restart
boundaries. Cleanup runs every second and caps each sweep at 29 seconds, leaving
time for two passes and a cleanup tick within the 60-second deletion bound;
`minio_cleanup_at_the_artifact_count_limit_finishes_within_the_bound` exercises
the maximum count, and `cleanup_rescans_artifacts_that_expire_during_a_sweep`
checks expiry during cleanup. Each reservation records an object generation in
ledger format v2; legacy format-v1 entries keep their original object path.
Retries use a fresh generation path, so expiry and orphan cleanup delete only
the generation they observed and cannot remove a concurrent retry's object;
restart cleanup removes unreferenced late writes. M1–M7 do not model this
management workflow; these tests are implementation evidence, not formal proof.
Support-artifact fill metrics publish the ledger's retained artifact count and
recorded bytes alongside their configured limits; `support_artifact_usage_reports_exact_ledger_fill`
asserts the exact `(2, 18)` count/byte result. This observability adds no
artifact transition or M1–M7 invariant.

PR #388 (issue #302) hardens the durable catalog audit-append retry
boundary against concurrent writers. The secret-store rotation audit writer
and the gateway authentication and authorization audit writers refresh their
catalog handle after an optimistic-revision conflict, then construct a new
transaction at the refreshed revision. The shared
`SECURITY_AUDIT_APPEND_ATTEMPTS` limit remains eight attempts; exhausted
retries, refresh failures, and other storage errors fail rather than
acknowledging an audit append that was not committed. Secret-store failures
also mark the security-audit storage health metric as degraded. The regression
`secret_rotation_refreshes_catalog_after_a_concurrent_audit_append` in
`secrets_management_durability_tests.rs` and
`gateway_security_audit_writers_refresh_after_catalog_conflicts` in
`crates/rockstream-gateway/src/server.rs` check that a stale writer
refreshes after another catalog handle commits, preserves earlier audit
records, and advances the catalog revision. This is a catalog revision/retry
boundary outside the M1–M7 worker, lease, frontier, and sink state machines;
the tests do not establish unbounded contention liveness, crash durability,
or assembled release-process qualification.

Issue #350 (PR #397) qualifies the four shared-slot PostgreSQL `pgoutput`
recovery boundaries in `crates/rockstream-gateway/tests/cdc_transaction_atomicity_tests.rs`:
pre-M3 crash (`restart-before-m3`), durable-M3/pre-slot-ACK crash
(`restart-after-m3-before-slot-ack`), mid-envelope three-table replication
disconnect/reconnect (`three-table-disconnect-resume`), and incompatible schema
rejection before commit (`schema-change-before-commit`). When a transport
disconnect occurs mid-envelope, `SharedPgOutputCoordinator::discard_interrupted_envelope`
clears both spilled and in-memory uncommitted change buffers before
`SourceRuntimeCoordinator::reopen_pgoutput_after_disconnect` reconnects under
the same fenced owner lease. This refines the M3 shared-slot recovery boundary
without altering the abstract FizzBee state machines.

Issue #348 (PR #396) enforces a coordinator-owned `pending_ack` and
`blocked_reason` gate in `SourceRuntimeCoordinator`. After a durable M3 source
commit succeeds, `pending_ack` blocks new snapshot or delta polling and M3
commits until `acknowledge_recovered` reconciles the committed epoch and offset
with the upstream source and awaits `resume`. During PostgreSQL `pgoutput`
recovery, `open_pgoutput`, table validation, confirmed-LSN inspection, and
credential rotation remain permitted under the active owner lease so the slot
can be opened and validated before `acknowledge_recovered` clears `pending_ack`.
This refines the M3 post-commit source-acknowledgement recovery boundary without
adding new formal transitions.

PR #408 (issue #303) upgrades the control-worker data-plane read protocol to
`ProtocolVersion::V4` (`WORKLOAD_SNAPSHOT_VERSION = 1`). When the gateway reads
a distributed workload snapshot, `ControlService` verifies that all deployment
shards are ready, checks each shard's active `ShardManager` lease owner and
token, and fans `ControlMessage::ReadWorkload` out to the owning workers. Each
worker verifies its local deployment and active shard lease before materializing
the durable SlateDB view rows and returning `WorkerMessage::WorkloadReadReport`.
Control rejects incomplete or lease-mismatched reports and returns the complete
snapshot to the gateway, preserving duplicate multiplicities and NULL values.
This read-path coordination does not alter the M1–M7 commit, frontier, sink, or
lease state machines.

Issue #305 strengthens the file-backed audit append boundary in
`crates/rockstream-control/src/audit.rs`. `FileAuditLog::append` writes each
JSONL event and calls `sync_all` on the file before returning success. On Unix,
the first append per writer also syncs the containing directory, covering
creation of the audit-log name. The round-trip test closes and reopens the log
and compares the complete ordered events. This is an implementation-level file
durability property, not a new M1–M7 transition. It does not make the audit
append atomic with the protected mutation, prove recovery after abrupt process
death, or ensure callers report append errors when they discard them; those
remain outside this slice.

Issue #276 qualifies the local filesystem object-store durability boundary below
the M1–M7 coordination state machines. Runtime, migration, and validated-file
store builders enable `LocalFileSystem::with_fsync(true)`, so successful local
object writes sync file data and affected parent directories. The bounded
`dm-log-writes` workflow marks after a successful `ShardDb::flush`, kills the
writer, and requires fresh-process recovery to match the complete epoch-2 state.
Its initial no-fsync run recovered epoch 1 after acknowledging epoch 2; the
fsync-enabled run passed on source `23f102add4f431c6a73d88b44a0cb073984b301b`
([run](https://github.com/trickle-labs/rockstream/actions/runs/41130677912)).
This is backend evidence, not a new formal transition. It qualifies only the
hosted Linux ext4/loop/`dm-log-writes` path; physical power loss, device caches,
and remote object-store guarantees remain unqualified. Full ACK and recovery
evidence is in the [versioned fault matrix](docs/testing/post-ack-durability-fault-matrix.md)
and the workflow artifact.

Issue #126 observes the existing M4 worker-disconnect and lease-reassignment
path together with M3 Kafka transaction recovery. `ControlService` emits the
`worker.disconnected` audit event when the worker session ends, before removing
the worker and reassigning its leases. This event supplies a failure-detection
timestamp; it neither grants ownership nor changes fencing or commit decisions.
The M3/M4 state machines therefore need no new transition or invariant.
`worker_failure_recovery_from_view_and_kafka` kills a real worker process with a
durable Kafka transaction pending, observes a replacement owner and higher lease
token, and compares complete typed weighted view history, source offsets, and
consumed Kafka records against independent expected results. A separate view
reader must return the correct relation at frontier 5 within the recovery
deadline. Corrupted values, duplicate records, suppressed progress, and a missed
deadline each fail their intended validator check. The versioned manifest and
actual observations are described in `docs/testing/worker-failure-recovery.md`.
This is one measured recovery sample, not a p99 estimate or qualification of
other chaos categories; process scheduling, broker/storage I/O, and elapsed time
remain implementation evidence outside the abstract FizzBee models.

Issue #278 covers the Kafka source-ack gap after an M3 checkpoint is durable.
When a restarted `KafkaSource` has no group assignment, it polls for assignment
and seeks assigned partitions to the checkpoint token before committing the
source ACK; poll errors or the 60-second deadline leave the ACK retryable. The
versioned Kafka+MinIO process test kills worker 1 after epoch 3 commits but before
offset 3 is acknowledged, then requires worker 2 to restore and acknowledge offset
3. Its independent oracle checks the complete weighted relation, sink log and
cursor, broker offsets, frontier, and worker identities; an offset-4 control must
fail before another poll. M1–M7 do not model Kafka group assignment or source
offsets, so this documents the external source boundary without adding an abstract
invariant (see `docs/testing/worker-source-ack-gap-recovery.md`).

Issue #298 covers the Kafka source poll-error boundary. If `poll_delta` consumes
records and then fails decoding a record, refreshing assignment, encoding the
next offset token, or building batches, it seeks assigned partitions back to the
input `after` token before returning the error. A retry with that token therefore
replays the same records instead of advancing past records from an unsuccessful
poll. `kafka_source_exactly_once_tests::real_broker_poison_retry_keeps_the_committed_offset`
sends valid/poison/valid records, requires two polls with the same token to
return the same `RS-1003` error, and verifies the broker offset stays at 1.
Kafka assignment and broker cursor state remain outside M1–M7, so this records
the concrete source-boundary obligation without adding an abstract transition.

Issue #289 qualifies the corresponding PostgreSQL logical-slot ACK gap. After
recovery and owner acquisition, the first coordinator-driven source operation
connects through `PostgresCdcSource::connect_pgoutput`; the real-process test
kills worker 1 after epoch 3 is durable but before the slot advances, then
checks worker 2's recovery against the exact weighted-view and read-committed
Kafka oracles. A future-slot-ACK mutation must be rejected. PostgreSQL slot/WAL
state remains an external source boundary outside M1–M7, so this adds real
cluster evidence without a new abstract invariant or a general CDC guarantee
(`docs/testing/postgres-cdc-kafka-minio-v1.md`). The adjacent spill-governor
atomic compatibility annotation changes no coordination transition.

Issue #338's partitioned `postgres_cdc` retention contract refines M3's
external source admission and ACK boundary, not M3's abstract record-level
transition. A partitioned source published without
`publish_via_partition_root = true` is rejected with `RS-4013` before the
gateway accepts child-relation changes as parent-table data. A `pgoutput`
TRUNCATE frame lacks row images, so the legacy row-only decoder fails closed
with `RS-4015` before acknowledging the containing transaction. The
relation-aware gateway instead reconstructs bounded row retractions from local
committed images, applying them atomically with the slot checkpoint (issue #339).
Neither path may silently advance the slot LSN or leave stale aggregates
presented as correct.
The M3 abstraction still requires durable input/output/checkpoint coupling
before source acknowledgement, but does not model PostgreSQL relation OIDs,
publication modes, partition DDL, or historical window state. Source-side
DETACH/DROP PARTITION emits no row-level retractions, and a fresh snapshot of
retained partitions cannot reconstruct already-pruned historical aggregates.
These limitations must remain explicit instead of asserting a new abstract
exactly-once or historical-resnapshot property.

Concrete evidence: `postgres_cdc::tests::pgoutput_truncate_row_only_paths_fail_closed_and_event_decodes`
checks row-only rejection and relation-aware frame decoding;
`postgres_cdc::tests::pgoutput_truncate_decodes_relations_flags_and_rejects_malformed_frames`
checks strict relation and flag validation;
`postgres_cdc::tests::partitioned_sources_require_root_publication_identity`
checks the admission guard; and the real PostgreSQL 16
`postgres_cdc_partition_retention_tests::partitioned_pgoutput_requires_root_identity_and_truncate_fails_closed`
checks parent publication identity, exact initial and post-pruning snapshot
transcripts, the child INSERT delta, unchanged slot acknowledgement on rejected
TRUNCATE, and missing-slot recovery refusal. It does **not** test preserving
closed TUMBLE aggregates through resnapshot, reconstructing missing WAL, or
publication-level DDL replay. Those require a separate durable-state model
and end-to-end recovery proof before being claimed.

Issue #122 adds a bounded production view-log adapter to Kafka. The M3 model
still abstracts epochs, not row contents. The adapter persists the full pending
envelope and view cursor before Kafka commit, then finalizes progress. Restart
fences the old producer and resolves the pending transaction through the existing
CheckBeforeCommit protocol. A snapshot is one atomic envelope before any live
epoch; all envelopes use partition zero. The real-process
`worker-sink-cursor-gap-kafka-minio-v1` scenario additionally kills a worker
after Kafka transaction 2 commits but before the MinIO-backed sink cursor is
finalized. No new FizzBee invariant is asserted.
The `worker-state-enospc-kafka-minio-v1` scenario separately fills a bounded
MinIO data tmpfs to OS ENOSPC before source checkpoint preparation, requires a
failed worker WAL write, checks that the Kafka group offset and committed state
stay at the previous epoch, then restores capacity and validates exact replay
in a replacement worker. The durability future may remain pending while the
backend is full. It is an external storage-failure test and adds no abstract
FizzBee transition.
`view_snapshot_changes_and_recovery_match_exact_consumer_stream` compiles the
production view, consumes real Kafka records, and compares independently specified
rows, signed weights, keys, and transaction boundaries. LFS reopen covers crashes
before snapshot/update/delete commit and after Kafka commit before progress save.
The exact oracle rejects wrong values, omitted deletions, and duplicate changes.
`sink.kafka` remains Experimental pending full Core release qualification;
marker tests alone cannot qualify row delivery.

The Rust 1.95 `collapsible_match` cleanup in `kafka_source.rs` and `kafka_sink.rs`
only moves existing predicates into match guards. Schema mismatches still
quarantine as `RS-1003`, and Kafka `CheckBeforeCommit` still retries unresolved
lookups without confirming absence. Existing coverage is
`kafka_poison_dlq_diagnostic_tests::test_poison_dlq_quarantines_schema_mismatch`,
`kafka_sink_guarantee_matrix_tests::kafka_sink_uncertain_broker_response_recovers_exactly_once_within_slo`,
and `kafka_sink_guarantee_matrix_tests::kafka_sink_lookup_timeout_does_not_confirm_absence_before_stable_end`;
no FizzBee transition changes.

Issue #133 / v0.72 R6 additionally bounds *suspended* worker-local exchange
credit waiters, separately from accepted in-flight batches and bytes.
`FlowController::acquire_credit` and `acquire_batch_permit` reserve one
atomic `CreditWaiterSlot` only after immediate row/batch admission fails,
up to `max_pending_requests`; saturation returns `RS-3006` before a new
queued request can retain state. A pending future's cancellation, task abort,
successful wakeup, or error drops its own reservation. For legacy row credits,
`ChannelWaiterSlot` also owns its per-channel `Notify` map reference and
reclaims the key after the last waiter, with pointer-identity fencing so
teardown and replacement cannot lose another channel's notifier.

`crates/rockstream-runtime/tests/v072_exchange_credit_waiters.rs` asserts
the actual quota/overflow/release state for immediate admission, saturated
row and batch waits, abort and successful wakeup, oversized rejections, and
32 cancelled distinct channels without retained notifier keys. Three
targeted `flow_control` unit regressions exercise notify-before-recheck
ordering and zero-reservation fast paths. These are local Tokio-future and
resource-owner invariants: they do **not** change the abstract M1–M7
frontier, lease, or durable-commit transitions and cannot prove fairness or
RSS limits. The fixed-owner capacity/retry behavior in
`formal/edge_quota_exhaustion.fizz` remains an abstraction, not a model of
futures or per-channel notifier identity. This documents the formal boundary
required by DC.2; the v0.72 resource inventory, physical memory bounds,
producer-side pressure and release-process evidence remain incomplete.

Issue #236 strengthens exchange reservation identity after channel teardown.
An acknowledgment carries only the channel key and epoch/sequence, not a unique
channel generation. Consequently, a key that has delivered a frame is retired
for the lifetime of its controller: a delayed acknowledgment must not release
credits held by a replacement channel with the same key. Fresh keys that have
never delivered remain reusable. Reservation handoff and release compare the
owning channel token before changing per-channel row, batch, or byte accounting;
aggregate outstanding credits remain attached to the original reservation
until its own completion or teardown. A late or duplicate ACK cannot transfer
ownership to another channel. The production
`v072_exchange_credit_waiters` and flow-controller lifecycle tests assert
this accounting through cancellation, teardown, and stale ACKs. The associated
Verus ownership kernel proves only the local owner/release arithmetic.
The abstract FizzBee M1–M7 models do not contain channel generations, Tokio
permits, or per-channel byte budgets, so they do not prove ACK identity or wire
liveness. This is an implementation-level refinement under the DC.2
coordination-model coupling rule, not a new abstract transition.

Issue #117 closes an implementation-level liveness gap in exchange flow control.
`FlowController::acquire_batch_permit`, used by `WorkerStreamMultiplexer::send_frame`,
and the separately reachable row-only `acquire_credit` register their Tokio
notification future before checking capacity. A release after a failed check but
before awaiting that future must remain observable; row-only releases also notify
batch-permit waiters sharing the row budget. Capacity is still checked under the channel lock,
so one released row admits exactly one acquisition even when multiple waiters wake.

The seven barrier-controlled regressions in
`crates/rockstream-runtime/src/exchange/credit_wait_tests.rs` pause the real wait
loops in that gap, drive production sends through a controlled outgoing queue,
and compare complete frame and completion/accounting transcripts. With budget one,
one release must complete the next acquisition within a bounded deadline, leaving
exactly one outstanding row and zero available credit; its release restores zero
outstanding rows and one available credit. Two waiters require two successive
releases, send reservations release through matching acknowledgements, and
batch-permit coverage includes a legacy row-only credit release.
These tests cover Tokio notification ordering outside the abstract M1–M7 consensus
state machines; no new FizzBee transition or liveness proof is claimed.

Issue #116 makes worker-local exchange reservation ownership explicit in
`WorkerStreamMultiplexer::send_frame`: admission reserves rows, batches, bytes,
and pending requests together. Cancellation or failure before transport enqueue
releases the reservation. Queue publication transfers ownership without an
intervening suspension to acknowledgement accounting keyed by channel, epoch,
and sequence; cancelling the producer after publication cannot release delivered
work. A matching acknowledgement releases one queued reservation, including each
overlapping retransmission. Shared-memory completion, durable upload completion,
and exchange teardown release the corresponding reservations without a later ack.
Admission registers its wakeup before checking capacity so release cannot be lost.
The `production_sender_*` tests in
`crates/rockstream-runtime/src/exchange/multiplexer.rs` exercise the production
sender through controlled queue and acknowledgement barriers: each non-row limit
is saturated independently while row credits remain, oversized frames fail
without delivery or accounting changes, and cancellation before delivery restores
the complete budget for a subsequent full-budget weighted batch. Post-delivery
cancellation retains the reservation until acknowledgement; stale acknowledgements,
overlapping retransmissions, failed sends, durable delivery, and teardown have
exact accounting and complete batch oracles. These transport budgets and Tokio
task cancellation are implementation-level concerns absent from the M1–M7
models; durable epoch acceptance, frontier publication, and fencing transitions
remain unchanged. The runtime tests supply this coverage without claiming a new
FizzBee invariant or adding an abstract protocol transition.

Issue #114 adds TopK spill/checkpoint recovery conformance at the M1 storage
boundary. `ShardDb::set_fail_scans` injects a prefix-scan error before returning
records; it does not change durable storage or the coordination state machine.
`topk_storage_failures_leave_full_state_unchanged` in
`crates/rockstream-ops/src/topk.rs` compares every accepted partition and stored
spill record after scan, corruption, and atomic write failures.
`topk_truncated_checkpoint_returns_corruption` rejects a malformed persisted
record without returning a partial operator. The LFS and MinIO
`*_topk_spilled_state_recovers_after_close` tests checkpoint actual spilled rows,
close/reopen the same backend, and compare complete weighted outputs with
uninterrupted execution. TopK ranking and record decoding remain data-plane
concerns under §1.2; these tests retain M1's atomic `WriteBatch` assumption and
add implementation coverage without introducing a new FizzBee transition.

Issue #108 adds a real three-control-process M7/M4 authority-loss oracle in
`crates/rockstream-sim/tests/control_plane_ha_tests.rs`:
`three_process_sigkill_rejects_stale_writes_and_recovers_exact_rows`
(SIGKILL without bootstrap) and
`three_process_live_isolation_rejects_stale_writes_and_recovers_exact_rows`
(disconnect old leader from the Raft network while its process stays alive).
Both use real worker-facing `FenceWrite` authorization before durable shard
writes, compare the exact pre/post-transition accept/deny transcript,
reopen persistent storage, and compare the entire row map against the
independent acknowledged history. This extends M7-S1/S2/S3 and M4-S1/S3
conformance: a current leader must hold a recent voting quorum, and an
isolated former leader must fail closed rather than validate a stale lease.
The older `lease_ha_leader_kill_tests.rs` tests are explicitly relabeled
as orderly shutdown/fresh bootstrap and forced demotion, respectively; they
are not automatic leader-death or network-partition evidence.



Issue #107 makes control startup reconcile persisted M6 migrations instead of
dropping the recovered records. Restart from Copying, FencingOld and Verifying
requires a live driver and therefore surfaces a typed blocked outcome without
advancing the M6 state machine or altering lease ownership and bucket contents.
GcEligible may resume donor cleanup only when cleanup intent was durably recorded
before the interruption, a cutover epoch and completed verification are recorded,
recipient lease ownership exists, and the donor database is explicitly available.
Cleanup uses idempotent per-key deletion; a persisted Done record with cleanup
intent is archived even if history was already written. An unsupported replay
remains blocked with its complete active record intact. These startup choices
preserve the existing M6-S1 single-authority and M6-S3 cutover/frontier rules
rather than introducing any new model state or migration ownership policy.
The production startup regressions in
`crates/rockstream-control/tests/migration_startup_recovery_tests.rs`
assert exact blocked states and intact records for the four phases, partial
cleanup completion, both terminal archive interruption windows, complete
donor/recipient maps, unchanged authoritative leases and unrelated buckets,
and idempotent second startup. The abstract M6 FizzBee model remains unchanged.


Issue #106 tightens the changelog checkpoint coordinator's final-confirmation
snapshot: after each shard records its durable contribution, the last shard
confirmation must commit a complete manifest and matching contributions map
from the same completed round. Confirmations may interleave in either order;
a per-shard map snapshot taken before final confirmation is not a valid commit
oracle. This is an implementation-level atomicity boundary within the M1-S1
all-shard checkpoint completion rule, not a new FizzBee transition. The
sequential and both barrier-synchronized concurrent schedules are asserted by
`changelog_manifest_waits_for_every_durable_shard_contribution` and
`concurrent_changelog_confirmations_commit_complete_contributions_in_either_order`
in `crates/rockstream-control/src/checkpoint.rs`: exactly one complete callback,
matching latest committed manifest, and zero remaining alignment credits.

Issue #402 aligns worker execution, storage persistence, and resource control
with O(affected data) work without altering the abstract M1–M7 coordination
state machines. In `rockstream-storage`, `MergeTag::SumCount` (`0x05`) extends
the ADR 0004 merge operator across `ShardDb` and every `ShardReader` path so
aggregate sum/count deltas persist via blind merge operands within the existing
M1 atomic `WriteBatch` commit boundary, while `MeteredObjectStore` and
`PhysicalWriteTracker` on `ShardDb` / `StorageContext` measure physical
object-store bytes without changing durable prefixes or commit ordering. In
`rockstream-runtime`, `WorkerResourceController` and RSS-calibrated
`SourcePressureController` account for process RSS, local disk usage, and
shared SlateDB cache budgets; `FairChunkScheduler` cooperatively schedules
`ResumableChunkedOp` tasks (such as `ResumableJoinEpoch`, which commits
arrangement updates atomically only upon completion and leaves arrangements
unchanged on cancellation); `ShardActorRegistry::register_owned` runs
single-owner pipelines without per-batch `Mutex` contention; and
`partition_batch_by_capsule` reuses pre-encoded `BatchKeyCapsule` hashes for
exchange routing. Exactness, recovery, blind-merge persistence, budget
calibration, and cancellation rollback are verified by
`crates/rockstream-storage/tests/issue_402_adr0004_merge_proof_tests.rs`,
`crates/rockstream-ops/tests/issue_402_scale_invariance_tests.rs`,
`crates/rockstream-ops/tests/issue_402_fusion_lock_profile_tests.rs`, and
`crates/rockstream-runtime/tests/issue_402_rss_fairness_stress_tests.rs`.
These are worker-local storage, execution, and scheduling refinements under the
DC.2 coupling rule; epoch-commit atomicity, frontier publication, and fencing
transitions in `formal/m1_epoch_commit.fizz`–`formal/m7_control_plane_ha.fizz`
remain unchanged.

The v0.59.9 physical-commit-group extension is modeled by M1-S8 in
`formal/m1_epoch_commit.fizz`: logical epochs may stage independently, but the
published physical frontier advances only after a complete group is durable.
The v0.59.18 lifecycle, client, documentation & backend test closure (TST-007)
validates real backend restart/recovery against the verified M1-M7 state machine.
MinIO container registry pins used by storage integration tests are test
infrastructure; changing the registry host for the same MinIO release does not
change the model or its assertions.
The SlateDB v0.16/object_store v0.14 upgrade changes storage API calls and path
construction only; durable object prefixes, commit ordering, and recovery state
transitions remain unchanged, so no FizzBee state-transition changes are needed.

To guard against vacuously-passing models (a model that never reaches the
interesting state trivially satisfies every `always`), each spec includes
`exists` coverage assertions
([FizzBee `exists`](https://fizzbee.io/design/tutorials/liveness/)):

- **COV-M1**: `exists` a state where a `Worker` crashes mid-commit and a
  different `Worker` recovers the shard.
- **COV-M2**: `exists` a state where two `FrontierAggregator`s contend for the
  publisher lease and one is fenced.
- **COV-M3**: `exists` a state where the sink crashes between `pre_commit` and
  `commit` for each idempotency profile.
- **COV-M4**: `exists` a state where a partitioned-but-alive worker attempts a
  commit and is rejected by the fence epoch.
- **COV-M5**: `exists` a state where the sink crashes mid-rename between
  `pre_commit` and `commit`, leaving a partial object at the final prefix,
  and recovery cleans it up via scan-and-delete before completing the commit
  (see §3.5 above).
- **COV-M7**: `exists` a state where the control-plane leader crashes
  mid-term, a new leader is elected at a higher term, and the stale leader's
  in-flight write (both the plain and shard-fence write families) is rejected
  (see §3.8 above).

The v0.66 management backup workflow uses the durable operation record as its
cross-process execution claim: only `pending` and `waiting` records may enter
the executor, while a `running` record is left to its current owner. The
paired process-level assertion is
`release_management_backup_idempotency_is_atomic_across_processes` in
`crates/rockstream-cli/tests/management_backup_process_tests.rs`. This
management workflow is outside the M1–M7 FizzBee state machines, but is
documented here to keep the runtime protocol and verification inventory
synchronized.

PR #411 (issues #406 and #352) extends the management protocol to operate
during active workloads without relaxing shard ownership. `MigrateShard` and
`DrainWorker` use a bounded source-delta handoff barrier while the donor
flushes/closes its shard, the lease transfers, the recipient reopens the shard
and redeploys active workloads, and routing is atomically updated to the new
owner and lease token. Recovery, rollback, and pre-transfer cancellation share
the handoff path. This preserves M4's single-authority lease fencing and M6's
cutover/verification obligations; the implementation-level routing barrier and
workload redeployment add no new abstract M4/M6 FizzBee action or invariant.
`online_migrate_shard_moves_active_workload_and_updates_routing_atomically`
and `online_drain_worker_moves_active_workload_to_healthy_recipient` in
`crates/rockstream-control/tests/online_migration_backup_streaming_tests.rs`
exercise the concrete live-worker handoffs.

PR #429 (issue #403) adds `ElasticRebalancePolicy` as a deterministic,
read-only proposal: it considers healthy active workers with finite headroom,
compatible protocol and storage formats, and the same shared shard store; it
requires minimum donor residency and either shard-count imbalance or sustained
headroom pressure. It proposes one move only after distinct increasing
frontiers within one membership generation, with a stable operation ID. The
existing migration executor still revalidates ownership and performs the
handoff. `transfer_if_owner` compares shard, worker, and lease token while
preserving the latest mutable heat hint and minting a new fencing token, so
telemetry updates do not stale a valid handoff and stale owners remain fenced.
`elastic_scale_out_proposes_one_move_after_distinct_committed_frontiers`,
`elastic_policy_resets_on_membership_change_and_respects_residency`, and
`heat_updates_do_not_invalidate_a_fenced_handoff` cover these implementation
boundaries; the proposal adds no M4/M6 ownership action or invariant.

Issue #403 heavy/light join routing records a prepared source epoch before
fanout and applies its per-key and salted-row point mutations only after every
target acknowledges the durable epoch. Promotion retains historical high-side
rows on their original shard and installs the bounded low-side snapshot in the
same worker commit as the first salted delta. Replay includes that snapshot in
the execution identity; a changed replay cannot seed it twice. A key's high
side and shard identities remain fixed while live; the bounded bootstrap
snapshot is discarded after promotion and later low deltas stream normally.
Source-row ledger storage uses point records, so its total cardinality is
independent of the per-epoch memory budget. Arithmetic admission proves
absolute weighted join contribution bounds before SUM/COUNT regrouping. If an
epoch loses that admission, exact per-key sufficient summaries retract the
previous partial outputs and install a canonical output at the original
owner. The fallback checks each joined row's multiplication against paged
opposite-arrangement extrema; wide cancellation cannot hide scalar overflow.
The canonical mode remains durable even through an empty key so old local
arrangements are never executed again without an explicit cleanup generation.
`skew_join::tests` checks exact factorized output through promotion, historical
and salted retractions, both choices of high side, and changed-input replay.
The same tests check cancellation into canonical fallback, subsequent
retractions, journal restoration, and rejection of scalar overflow.
`weighted_join_restore_preserves_exact_retractions` also checks multiplicity
across eager and lazy classic-arrangement restoration. These concrete routing,
payload-budget, and arithmetic boundaries are not invariants proved by M1–M7;
the existing models only cover their fencing and commit coordination boundary.

`CreateBackup` now pins each active shard's durable checkpoint snapshot and
optional workload-specific object prefix without stopping concurrent writes.
Its export excludes control manifests newer than the selected checkpoint,
streams large object inventories and object bytes with bounded buffers, and
validates hashes before restore; durable GC pins protect selected checkpoints
and compaction horizons until release. These snapshot, object-store, and
GC-lifetime details remain outside the M1–M7 coordination abstractions.
`online_backup_succeeds_with_active_workload_and_concurrent_writes`,
`concurrent_newer_control_manifest_is_excluded_and_rejected_on_tamper`,
`gc_pin_protects_active_backup_and_compaction_horizon_until_release`, and
`large_inventory_and_large_object_streaming_export_and_restore` in the same
integration suite check the implementation boundaries, rather than claiming
additional FizzBee proof.

Postgres CDC polling consumes one credit for every queued change in a complete
transaction, including changes at or before the caller's offset that are
filtered from the returned batch. The exact boundary is covered by
`cdc_poll_credits_count_filtered_records_exactly` in
`crates/rockstream-connectors/tests/cdc_transaction_atomicity_tests.rs`.

Key-affinity source deltas route each row through the configured source routing
column, an FNV virtual bucket, and rendezvous ownership before forwarding a
`RuntimeExchangeMessage` to the owning worker. The control plane waits for
per-request worker progress but does not retain row payloads; the exact wire,
progress, and empty-delta behavior is covered by
`test_control_plane_retains_zero_row_payloads_or_output_history` in
`crates/rockstream-control/tests/control_plane_decoupling_tests.rs`. This
data-plane routing path is outside the core M1–M7 FizzBee state machines.

The v0.67.1 state beyond RAM architecture bounds memory through spill governors,
streaming paged scans, and demand-loaded state restoration in
`crates/rockstream-runtime` and `crates/rockstream-storage`. Bounded write buffering
and disk occupancy limits fail closed with RS-5003 and RS-2021, verified by
`crates/rockstream-runtime/tests/spill_budget_governor_tests.rs`,
`crates/rockstream-runtime/tests/paged_recovery_tests.rs`, and
`crates/rockstream-storage/tests/paged_scan_tests.rs`. While outside the core
M1–M7 FizzBee models, the storage and recovery paging protocols conform to the
recovery driver invariants.

In-flight Z-set epoch compaction accumulates signed row delta weights within active
100–300ms micro-batch epoch windows prior to persistence or network exchange in
`crates/rockstream-runtime`. Offsetting modifications collapsing to zero net weight
(`weight == 0`) are omitted from downstream arrangement lookups, storage flushes, and
shuffle frames, while surviving non-zero weights collapse into a single emitted update.
This in-memory compaction is outside the core M1–M7 FizzBee coordination state machines
(operating entirely within single-epoch micro-batch buffers), verified by
`crates/rockstream-runtime/tests/in_flight_zset_epoch_compaction_tests.rs` with exact
output assertions covering net-zero omission and window boundary drains. Worker-wide
configuration updates validate positive, ordered duration bounds and reject a window
outside them before replacing the accepted config; the `client.rs` regression asserts
an invalid update preserves the prior value. This setter is local configuration and
adds no M1–M7 coordination transition.

The v0.69 PostgreSQL CDC golden connector establishes the complete snapshot and
WAL fence coordination protocol, quad-LSN progress persistence, transaction
grouping bounds, bounded worker budgets, and schema evolution isolation in
`crates/rockstream-connectors` and `crates/rockstream-gateway`. Durable catalog
reconstruction preserves transactional idempotency across snapshots and log
compaction (`crates/rockstream-storage/src/catalog/mod.rs`). While external CDC
ingestion is outside the internal M1–M7 FizzBee consensus models, the fence
coordination and acknowledgment barrier protocols adhere to the end-to-end
guarantee matrix covered by
`crates/rockstream-connectors/tests/postgres_cdc_guarantee_matrix_tests.rs` and
`crates/rockstream-gateway/tests/source_ddl_postgres_kafka_tests.rs`.

Issue #347 refines the **PostgreSQL CDC initial snapshot-to-WAL handoff**:
`capture_source_snapshot` and `capture_pgoutput_snapshot` now create a
`pgoutput` logical replication slot through a replication-mode connection with
an exported snapshot. Before scanning any relation, the read-only
repeatable-read SQL transaction binds that exported MVCC snapshot via
`SET TRANSACTION SNAPSHOT`, and the source records the slot's atomic
`consistent_point` as the snapshot LSN. This replaces the non-atomic pairing
of an independently opened snapshot transaction and
`pg_current_wal_lsn()`. All imported relations share the same snapshot and
fence; changes committed before slot creation appear in the snapshot, while
subsequent commits are consumed from WAL after the fence, rather than being
missed or replayed twice.

**Safety / recovery boundary:** an active slot is rejected rather than
replaced (RS-4013), and a missing checkpointed slot remains fail-closed
(RS-4011). Snapshot capture must complete before normal CDC processing;
a checkpointed restart resumes from durable source progress rather than
creating a new bootstrap snapshot. This refines M3's source progress and
checkpoint-coupled commit assumptions but does not extend the M1–M7 FizzBee
models to PostgreSQL MVCC snapshots, replication slots, or WAL records.
The exact-once handoff obligation is checked against real PostgreSQL by
`postgres_cdc_synchronized_snapshot_handoff_is_exact_across_restart`
in `crates/rockstream-connectors/tests/postgres_cdc_guarantee_matrix_tests.rs`
and `pgoutput_gateway_synchronized_snapshot_handoff_multi_relation_and_restart_exact`
in `crates/rockstream-gateway/tests/cdc_transaction_atomicity_tests.rs`.
Together they exercise in-flight commits at slot creation, concurrent
INSERT/UPDATE/DELETE after snapshot binding, multi-relation gateway/view
materialization, and checkpointed restart without gaps or duplicates.

Issue #339 extends that **external PostgreSQL pgoutput boundary** with
transactional `TRUNCATE` semantics. A decoded `T` message retains the enclosing
XID, relation IDs, and CASCADE / RESTART IDENTITY flags; the source-wide gateway
stages an ordered marker among INSERT / UPDATE / DELETE records, including when
the transaction spills. Under the shard commit lock, it expands each affected
relation's locally committed row images into negative deltas, first overlaying
earlier changes in the same upstream transaction. Thus `INSERT; TRUNCATE;
INSERT` retracts the preexisting and first inserted rows, while retaining the
last INSERT. A multi-relation `T` must retract each imported relation and every
reachable compiled materialized view in the **same M3 durable epoch** as the
source checkpoint and frontier advancement; no reader may observe a partial
truncate. An empty relation contributes no retractions.

**Safety / failure boundary:** if a relation route, row image, or complete
bounded scan is unavailable, or the expanded transaction exceeds the 65,536
DML-op / 8 MiB bound, the gateway blocks without advancing PostgreSQL's
confirmed slot LSN. The legacy row-only decoder cannot obtain these preimages,
so it rejects `T` and retains the failed frame on retry rather than silently
acknowledging its COMMIT. This is an implementation-level refinement of M1's
atomic-WriteBatch and M3's checkpoint-coupled epoch assumptions; the abstract
M1–M7 FizzBee models do **not** model PostgreSQL relation contents, `T` frames,
or source-slot state, and therefore do not establish this CDC correctness claim.
Concrete proof obligations are exercised by
`pgoutput_truncate_decodes_relations_flags_and_rejects_malformed_frames`,
`truncate_markers_preserve_order_in_a_spilled_envelope`,
`truncate_expansion_retracts_preexisting_and_pending_rows_in_wire_order`,
`truncate_preimage_scan_refuses_oversized_state_without_partial_rows`,
`postgres_cdc_row_only_truncate_retries_same_frame_without_ack`, and the real
PostgreSQL gateway test
`pgoutput_truncate_retracts_nonempty_views_and_survives_gateway_restart`.
The last test covers nonempty tables, flags, same-transaction ordering,
multi-relation changes, dependent views, later writes and restart replay; see
`docs/connectors.md` for the documented operating bounds.

The v0.70 Kafka golden connector provides external streaming ingestion with
partition offset watermark coordination, bounded buffer consumer groups,
rebalance fence isolation, and schema policy verification in
`crates/rockstream-connectors/src/kafka_source.rs`. While external Kafka consumer
protocol dispatch is outside the internal M1–M7 FizzBee consensus models, offset
advancement barriers and partitioned stream ingestion integrate with the worker
epoch progress protocol and are verified by integration test coverage and CLI
template initialization tests.

The v0.71 operational observability and diagnostics release provides canonical
health dimensions, a 10-field status model, 12 doctor probes, and authoritative
SQL catalog tables (`rockstream_catalog.*`). While diagnostic inspection and
metrics export are outside the internal M1–M7 FizzBee consensus models, health
and status evaluations reflect durable shard/worker state and are verified by
integration test suites and deterministic simulation tests.

PR #453 (issue #304) bounds KEK rotation staging at 1,000,000 entries and 64
MiB of serialized values (including the durable audit outbox record), and caps
secret-store rotation-lock admissions at 64. An over-limit item is rejected
before it is added to the durable batch or applied to in-memory secrets. The
`secret_store.rs` tests `kek_rotation_staging_accepts_exact_limits_and_rejects_overflow`,
`secret_rotation_waiter_overflow_reports_exact_error_and_fill`, and
`kek_rotation_staging_gauges_clear_after_drop` check the exact boundary and
error, waiter fill and rejection, and staging-gauge reset. These are
implementation-level resource-admission assertions: M1–M7 do not model secret
rotation or store waiters, so this slice adds no FizzBee transition. Connector
credential-rotation continuity remains open.

A failing `exists` assertion means the fault is not being explored and the
corresponding `always` proofs are untrustworthy — treated as a build failure.

### 3.7 Invariant → Runtime Assertion Mapping (Delivery Artifact)

Per the TigerBeetle assertion discipline ([DESIGN.md §17.3](DESIGN.md)), every
FizzBee invariant has a corresponding Rust paired assertion. This table is a
**required deliverable** maintained alongside the specs; CI cross-checks this
concretely via `scripts/check-invariant-pairs.sh` (wired into the `check` job,
self-tested by `scripts/check-invariant-pairs.test.sh`), which parses every
`always`/`always eventually`/`exists assertion` in `formal/*.fizz`, extracts
its `M<n>-S<n>`/`M<n>-L<n>`/`COV-M<n>` ID(s), and fails the build if any ID
lacks either a real `assert!`/`debug_assert!` site or a justified
`// INVARIANT-BY-CONSTRUCTION: <ID> — <reason>` comment somewhere in `crates/`
— so every row below has both a green FizzBee assertion and a present runtime
check, not just an aspirational claim.

| FizzBee invariant | Rust paired assertion ([DESIGN.md §17.3](DESIGN.md)) | Crate |
|---|---|---|
| M1-S1 | `INVARIANT-BY-CONSTRUCTION` comment in `crates/rockstream-storage/src/shard_db.rs::write_batch`: exactly one `slatedb::WriteBatch` is built from all ops and written via one `Db::write` call, so a torn intermediate is structurally unobservable — no separate runtime `assert!` needed. | `rockstream-storage` |
| M1-S2 | Assert `committed_epoch` non-decreasing before `WriteBatch` build and after `ShardDb` decode. | `rockstream-storage` |
| M1-S3, M1-S4 | `INVARIANT-BY-CONSTRUCTION` comment at the `RecoveryDriver::recover_all` checkpoint boundary (`crates/rockstream-runtime/src/recovery.rs`): `cluster_committed` is derived fresh from `checkpoint.shards`' per-shard frontier keys on every call — there is no separate control-plane-cached copy anywhere in the crate that could diverge from it, so CALM monotonicity/verifiability cannot be violated by a stale comparison. | `rockstream-runtime` |
| M1-S5 | Assert epoch-keyed replay produces byte-identical state (crash-replay test). | `rockstream-storage` |
| M1-L1 (liveness) | `test_recovery_bit_identical_lfs`/`_minio` (`crates/rockstream-sim/tests/checkpoint_recovery.rs`) assert the recovered reader's state matches pre-crash values immediately after `RecoveryDriver::recover_shard`, witnessing that recovery does not stall epoch progress; `crates/rockstream-control/src/checkpoint.rs` alignment snapshot tests confirm barrier holder attribution and clearing. Spec: `formal/m1_epoch_commit.fizz` M1-L1. | `rockstream-sim`, `rockstream-control` |
| COV-M1 | Same tests as M1-L1 above: `db.close()` simulates the crash, and the post-recovery assertions witness progress resumed after it, reaching the coverage-witness state (`crash_occurred` and epoch progress). Spec: `formal/m1_epoch_commit.fizz` COV-M1. | `rockstream-sim` |
| M2-S1, M2-S2 | Assert published frontier `≤` true frontier; assert meet associativity before publish and after read. | `rockstream-control` |
| M2-S3, M2-S4 | Assert single CAS-holder of `frontier/leader`; assert `sync:true` flush before lease-handoff read. Durability: `crates/rockstream-control/tests/frontier_lease_tests.rs::frontier_leader_lease_cas_survives_restart_lfs`/`_minio_tc` and `sync_flush_before_lease_handoff_read_lfs`/`_minio_tc` (v0.45.6 S7). | `rockstream-control` |
| M2-L1 (liveness) | `frontier_lease_tests.rs::frontier_leader_lease_cas_survives_restart_lfs`/`_minio_tc` assert `published_frontier` survives a restart and is observed by the recovering handle — publication progress is not lost across a crash. Spec: `formal/m2_frontier_agg.fizz` M2-L1. | `rockstream-control` |
| M2-L2 (liveness) | Same tests as M2-L1: a second aggregator acquires with a strictly higher token after the first's simulated crash and continues publishing successfully — failover progress. Spec: `formal/m2_frontier_agg.fizz` M2-L2. | `rockstream-control` |
| COV-M2 | `crates/rockstream-sim/tests/frontier_publisher_election.rs::three_frontier_aggregators_stale_publisher_never_republishes` (v0.45.6 S8): three simulated `FrontierAggregator`s contend for the same `frontier/leader` CAS record; `buggify!("frontier.stale_publish_race", p)` forces a fenced aggregator to attempt a late publish after a new leader's CAS has already succeeded, reaching the `fencing_occurred` coverage-witness state and asserting the stale attempt is always rejected. Spec: `formal/m2_frontier_agg.fizz` COV-M2. | `rockstream-sim` |
| M3-S1–S4 | Assert idempotency-key uniqueness before `prepare`; assert one external artifact per key after recovery. Specifically: `assert_no_duplicate_delivery` (M3-S1), `assert_no_lost_delivery_after_checkpoint` (M3-S2), `assert_epoch_committed_only_after_cluster_checkpoint` (M3-S3), `assert_recovery_dispatch_idempotent` (M3-S4) — all in `crates/rockstream-connectors/src/sink_connector.rs`. Checkpoint-coupled commit is enforced by the verified adapter boundary (`CoupledBatchDescriptor` / `commit_m3` in `crates/rockstream-connectors/src/source_epoch.rs`), mechanically deriving and validating coupled mutations before delegating to `coupled_commit_is_durable`. | `rockstream-connectors` |
| COV-M3 | `crates/rockstream-connectors/tests/kafka_tx_timeout_tests.rs::seeded_kafka_tx_timeout_fault_injection_across_seeds` uses `buggify!("kafka.tx_timeout", p)` to force the broker to abort an open transaction between `pre_commit` and `commit`, reaching the coverage-witness state, then drives `CheckBeforeCommit` recovery and asserts exactly-once delivery. Spec: `formal/m3_sink_2pc.fizz` COV-M3. | `rockstream-connectors` |
| M3-S1, M3-S4 — unknown Kafka delivery | `crates/rockstream-connectors/tests/kafka_sink_guarantee_matrix_tests.rs::{kafka_sink_uncertain_broker_response_recovers_exactly_once_within_slo,kafka_sink_crash_before_commit_has_no_visible_payload_and_recovers_exactly}` drop the real EndTxn response or request, restart, and block lookup while another producer remains usable. They assert exact `RS-4030` errors, unchanged full topic key/payload sequences, and one original record plus resolved delivery/staging state after two recovery attempts with lookup restored. `kafka_sink_lookup_timeout_does_not_confirm_absence_before_stable_end` covers unresolved transactions; `crates/rockstream-connectors/src/kafka_sink.rs::tests::lookup_distinguishes_setup_poll_absence_and_presence` checks the other lookup outcomes. | `rockstream-connectors` |
| M4-S1, M4-S3 | `assert_valid_writer(shard_id, token, current_token, …)` in `crates/rockstream-runtime/src/fence.rs` before every epoch commit; `assert_single_lease_holder(shard_id, count)` checked after every lease `acquire`/`force_acquire` call. Panics with `RS-1702` on stale token. Spec: `formal/m4_self_fencing.fizz` M4-S1, M4-S3. | `rockstream-runtime` |
| M4-S2 | `SelfFenceGuard::must_self_fence()` / `assert_within_deadline()` in `crates/rockstream-runtime/src/fence.rs`; worker must call `guard.tick(can_reach_control)` on every heartbeat and terminate when `must_self_fence()` returns `true`. Panics with `RS-1702` on deadline exceeded. Spec: `formal/m4_self_fencing.fizz` M4-S2. | `rockstream-runtime` |
| M4-S4 | No `assert!` fires when an object-store-only partition occurs (worker cannot reach object store but can still reach control plane): the worker blocks (backpressure) rather than self-fencing, because lease validity is determined by control-plane contact alone. Verified by `test_checkpoint_under_slow_input` (object-store stall → backpressure, not panic). Spec: `formal/m4_self_fencing.fizz` M4-S4. | `rockstream-runtime`, `rockstream-sim` |
| M4-L1 (liveness) | `RecoveryDriver::progress().fraction()` in `crates/rockstream-runtime/src/recovery.rs` is the `recovery_progress` metric; after any single-worker failure, a new worker eventually calls `recover_shard` and the fraction reaches 1.0. Verified by `test_recovery_bit_identical_lfs` and `test_recovery_bit_identical_minio`. Spec: `formal/m4_self_fencing.fizz` M4-L1 (`liveness: nondeterministic`). | `rockstream-runtime` |
| M4-L2 (liveness) | Under transient object-store brownout, `ObjectStoreBrownoutGuard::try_commit_epoch` returns `BrownoutStatus::Blocked` (not permanent error); once the brownout ends, commits resume. Verified by `proof_brownout_backpressure_bounded_at_limit` and `proof_object_store_blackout_60s_recovers_cleanly`. Spec: `formal/m4_self_fencing.fizz` M4-L2. | `rockstream-sim` |
| COV-M4 | `test_self_fence_on_partition` in `crates/rockstream-sim/tests/checkpoint_recovery.rs` uses `buggify!("control.partition", 1.0)` to force the partition scenario, then calls `assert_valid_writer(shard_id, w1_token, w2_token, …)` and asserts it panics — directly observing the fence-rejection path that COV-M4 requires to be reachable. Spec: `formal/m4_self_fencing.fizz` COV-M4. | `rockstream-sim` |
| M5-S1, M5-S3 | `assert_commit_pointer_atomic(connector_id, epoch, observed_len, expected_len)` in `crates/rockstream-connectors/src/sink_connector.rs`, called from `object_store_sink.rs`'s commit path — panics if the final-prefix object is ever observed truncated relative to its expected byte length. Spec: `formal/m5_cold_tier_sink.fizz` M5-S1, M5-S3. | `rockstream-connectors` |
| M5-S2 | `assert_no_lost_delivery_after_checkpoint` (reused from M3-S2 — no data loss is the same invariant across the sink protocol family). Spec: `formal/m5_cold_tier_sink.fizz` M5-S2. | `rockstream-connectors` |
| M5-L1 (liveness) | `test_partial_write_recovery_lfs` / `test_partial_write_recovery_minio_tc` in `crates/rockstream-connectors/tests/partial_write_recovery_tests.rs` drive `ObjectStoreSink` through `partial_write_probability=0.5`-injected crashes and assert the commit protocol always reaches a fully committed, non-duplicate terminal state. Spec: `formal/m5_cold_tier_sink.fizz` M5-L1. | `rockstream-connectors`, `rockstream-sim` |
| COV-M5 | Seeded `SimRuntime` test in `crates/rockstream-connectors/tests/partial_write_recovery_tests.rs` uses `buggify!("object_store.partial_write", p)` to force a mid-rename truncation, then asserts `assert_commit_pointer_atomic` holds across seeds while the sink recovers. Spec: `formal/m5_cold_tier_sink.fizz` COV-M5. | `rockstream-connectors`, `rockstream-sim` |
| M6-S1 | `assert_single_authoritative(record)` in `crates/rockstream-control/src/migration.rs` enforces that exactly one side is authoritative at every migration state boundary; `worker_drain_tests.rs::drain_completes_after_all_shards_migrate` and `shard_migration_sim_tests.rs::{migration_converges_under_buggify_seed,donor_killed_mid_dual_writing_recovers_sim,donor_killed_mid_cutover_recovers_sim}` prove the control path never leaves a stuck or dual-authoritative state. Spec: `formal/m6_shard_migration.fizz` M6-S1. | `rockstream-control`, `rockstream-sim` |
| M6-S2 | `dual_write_zero_loss_tests.rs` in `crates/rockstream-runtime/tests` replays accepted writes across donor+recipient and asserts recipient state is bit-identical by `CATCHING_UP` exit; the happy-path `shard_migration_sim_tests.rs::migration_converges_under_buggify_seed` and real-network `shard_migration_tc_tests.rs::live_migration_zero_loss_tc` carry the same zero-loss claim through seeded reordering and a TC cluster. Spec: `formal/m6_shard_migration.fizz` M6-S2. | `rockstream-runtime`, `rockstream-control`, `rockstream-sim` |
| M6-S3 | `gc_eligible_blocked_until_consumer_frontier_passes_cutover` in `crates/rockstream-control/tests/shard_migration_state_machine_tests.rs` blocks `GC_ELIGIBLE` until the tracked minimum consumer frontier reaches `cutover_epoch`; `MigrationConsumerFrontierTracker` is the bounded runtime mirror. Spec: `formal/m6_shard_migration.fizz` M6-S3. | `rockstream-control` |
| M6-L1 (liveness) | `MigrationCoordinator` drives `PLANNED → … → DONE/ABORTED`, with timeout-to-`ABORTED` wired to `RS-1030`; seeded `shard_migration_sim_tests.rs::{migration_converges_under_buggify_seed,donor_killed_mid_dual_writing_recovers_sim,donor_killed_mid_cutover_recovers_sim}` and `worker_drain_sim_tests.rs::drain_converges_under_buggify_seed` assert progress to a terminal state, never a stuck migration/drain. Spec: `formal/m6_shard_migration.fizz` M6-L1 (`liveness: nondeterministic`). | `rockstream-control`, `rockstream-sim` |
| COV-M6 | Coverage obligations are mirrored by the seeded `SimRuntime` tests above, the durability tests `migration_record_durability_tests.rs::{migration_record_survives_restart_lfs,migration_record_survives_restart_minio_tc,test_interrupted_migration_progress_survives_restart_lfs_and_minio}` and `worker_drain_durability_tests.rs::{draining_state_survives_restart_lfs,draining_state_survives_restart_minio_tc,test_interrupted_drain_progress_survives_restart_lfs_and_minio}`, plus the real-network drills `shard_migration_tc_tests.rs::{live_migration_zero_loss_tc,donor_killed_mid_dual_writing_tc,donor_killed_mid_cutover_tc}` and `worker_drain_tc_tests.rs::drain_completes_zero_downtime_tc`. Spec: `formal/m6_shard_migration.fizz` COV-M6. | `rockstream-control`, `rockstream-runtime`, `rockstream-sim` |
| M7-S1 | `assert_single_control_leader(term, node_id, …)` in `crates/rockstream-control/src/raft.rs`. Spec: `formal/m7_control_plane_ha.fizz` M7-S1. | `rockstream-control` |
| M7-S2 | `assert_write_requires_leadership(role, term, …)` in `crates/rockstream-control/src/raft.rs`, backing the `require_leader()` guard in all three v0.45.2 write paths — `ControlService` (shard-lease grant), `ShardScheduler` (shard-assignment, `crates/rockstream-control/src/scheduler.rs`), and `rockstream_sql::workload_catalog::WorkloadCatalog` (workload-catalog writes); rejected non-leader writes return `RS-1731`. Spec: `formal/m7_control_plane_ha.fizz` M7-S2. | `rockstream-control`, `rockstream-sql` |
| M7-S3 | `assert_valid_control_leader_epoch(write_epoch, current_epoch)` in `crates/rockstream-runtime/src/fence.rs` (alongside M4's existing `assert_valid_writer`, per `.claude/v0.45.2-plan.md` §6); the shard fence token is derived from `control_leader_epoch(term, leader_id)` in `crates/rockstream-control/src/raft.rs` and packed into the token by `ShardManager::mint_token`. Spec: `formal/m7_control_plane_ha.fizz` M7-S3. | `rockstream-control`, `rockstream-runtime` |
| M7-L1 (liveness) | `RaftNode` election loop in `crates/rockstream-control/src/raft.rs` eventually elects a new leader after `CrashLeader`/process kill, verified by `control_plane_ha_tests.rs::three_node_raft_elects_single_leader` (multi-seed) and the real-cluster drills `control_plane_ha_tests.rs::three_node_tc_cluster_boots_and_elects_leader` and `leader_kill_recovers_within_budget_tc`/`_sim` (v0.45.2 S4: a real 3-container `rockstream --role=control --daemon` TestContainers cluster survives a real `docker kill` of its leader and elects a new one within the DESIGN.md §11.5 recovery-time budgets, with zero split-brain shard grants, paired with a `SimRuntime`-style seeded equivalent). Spec: `formal/m7_control_plane_ha.fizz` M7-L1 (`liveness: nondeterministic`). | `rockstream-control`, `rockstream-sim` |
| COV-M7 | `control_plane_ha_tests.rs::leader_crash_composed_with_shard_fence_no_split_brain` forces a real leader crash (process/task shutdown) mid-write via `buggify!("control.leader_crash", p)`, combined with an in-flight shard-fence write, and asserts (multi-seed) the stale leader's captured epoch is rejected by `assert_valid_control_leader_epoch` and no split-brain shard grant occurs; `control_plane_ha_tests.rs::stale_leader_write_rejected_with_rs_1731` separately forces a mid-flight demotion via `buggify!("control.stale_leader_write", p)` and asserts `RaftHandle::require_leader` rejects the write. v0.45.2 S5 extends this coverage to a real one-at-a-time rolling restart of *every* control node in a live 3-node TestContainers cluster (`rolling_restart_preserves_worker_leases_and_quotas_tc`, paired with a `SimRuntime`-style `_sim` equivalent), asserting a worker's shard lease and a workload's `WorkloadCatalog` quota state both survive every single restart in the cycle byte-identically, backed by the new Raft term/vote durability tests `crates/rockstream-control/tests/raft_state_durability_tests.rs::raft_term_vote_log_survive_restart_lfs`/`_minio_tc`. Spec: `formal/m7_control_plane_ha.fizz` COV-M7. | `rockstream-control`, `rockstream-sim` |

---

## 4. Phased Implementation Roadmap

FizzBee modeling is sequenced to *precede* the Rust implementation of each
protocol, so the design is verified before code exists — the core value
proposition. Work aligns to the existing phase gates in
[NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md).

### 4.0 Tooling Prerequisite (during Phase 0)

Before any model is written, establish the verification toolchain as part of the
Phase 0 foundation ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md)
Phase 0):

- **D0.1** — Add a `formal/` directory at the workspace root for `.fizz` specs,
  a `fizz.yaml` config, and a `formal/README.md` indexing each spec to its
  DESIGN.md section and its M-id.
- **D0.2** — Pin a FizzBee version (container image or release binary) and add a
  `make verify` target that runs every spec headlessly and fails CI on any
  safety/liveness/`exists` violation.
- **D0.3** — Add a CI job `formal-verify` that runs `make verify` on every PR
  touching `formal/`, `DESIGN.md`, or any coordination crate
  (`rockstream-runtime`, `rockstream-control`, `rockstream-connectors`,
  `rockstream-storage`). Wire it to the same gate as `cargo test`.
- **D0.4** — Author `formal/conventions.md`: the role-naming, durability
  annotation, frontmatter-bounds, and `exists`-coverage conventions from
  Section 2, so every spec is uniform.

**Phase 0 exit add-on**: `make verify` runs in CI and is green (initially over a
trivial smoke-test spec proving the toolchain works), alongside the existing
SlateDB determinism gate.

### 4.1 Gate: M1 — Epoch-Commit (Phase 0 → Phase 1 boundary)

M1 is modeled at the *end of Phase 0 / start of Phase 1*, before the
`rockstream-runtime` epoch coordinator and `rockstream-storage` `WriteBatch`
builder are implemented ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md)
Phase 1, IVM-1 group commit).

Deliverables:
- **D1.1** — `formal/m1_epoch_commit.fizz`: `Worker`, `Shard`, `ObjectStore`,
  `ControlPlane` roles; `commit_epoch` as a non-atomic action with a crash-able
  yield point exactly at the `ObjectStore.put` boundary; duplicate-commit
  re-send action for idempotency.
- **D1.2** — Encode and pass safety M1-S1…M1-S5 and coverage COV-M1.
- **D1.3** — Encode and pass liveness M1-L1 under `fair` commit.
- **D1.4** — For any counterexample found, record it in `formal/findings.md`
  and translate it into a named `SimRuntime` regression seed stub
  ([DESIGN.md §17.6](DESIGN.md)) before fixing the model.
- **D1.5** — Populate the Section 3.7 mapping rows for M1 and confirm the
  matching Rust `assert!` sites are scheduled in the Phase 1 crash-replay exit
  criterion ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 1).

**Gate**: M1 spec green is a precondition for the Phase 1
crash-replay exit criterion ("`kill -9` mid-`WriteBatch` … output bit-identical
to an uninterrupted run"). The FizzBee model justifies that the protocol *can*
satisfy this; the Rust crash-replay test proves the code *does*.

### 4.2 Gate: M2 — Frontier Aggregation (Phase 5)

M2 is modeled at the *start of Phase 5*, before the control-plane frontier
aggregator and lease-based publisher are implemented
([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 5).

Deliverables:
- **D5.1** — `formal/m2_frontier_agg.fizz`: `Shard`, `FrontierAggregator`
  (symmetric, ×2), `ObjectStore`, `ControlPlane` roles; per-shard report via the
  explicit message-set mechanism (Section 2.3 B); publisher lease via
  `ObjectStore.cas` with a fencing token.
- **D5.2** — Encode and pass safety M2-S1…M2-S4 and coverage COV-M2.
- **D5.3** — Encode and pass liveness M2-L1, M2-L2 in `liveness:
  nondeterministic` mode with `fair<strong>` publish.
- **D5.4** — Add a multi-source antichain variant (fixed-length integer-vector
  frontier) proving the meet is correct for the vector `FreshnessToken`
  ([DESIGN.md §12.4](DESIGN.md)), not just scalar source-epochs.
- **D5.5** — Record findings; populate Section 3.7 M2 rows; align the runtime
  assertions with the Phase 5 frontier-aggregation stress test
  ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 5: "arbitrary
  frontier-report reorderings converge to the same cluster vector frontier").

**Gate**: M2 spec green is a precondition for the Phase 5 exit criteria
(multi-rate join correctness + bounded shuffle storage). The "reordering
converges" `SimRuntime` test ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md)
Phase 5) is the implementation mirror of M2-S1.

### 4.3 Gate: M3 + M4 — Fault Tolerance & Exactly-Once (Phase 6)

M3 and M4 are modeled at the *start of Phase 6*, before the cluster checkpoint
coordinator, recovery driver, 2PC sink protocol, and self-fencing are
implemented ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 6).
These are the highest-value models — Phase 6's entire premise is "survive any
single-node failure; exactly-once end-to-end," which is precisely what M3/M4
prove at the design level.

Deliverables — M4 (self-fencing) first, because M3 composes on top of a
correct single-writer guarantee:
- **D6.1** — `formal/m4_self_fencing.fizz`: `Worker` (×2–3), `Shard`,
  `ControlPlane`, `ObjectStore`; `Worker.can_reach_control` flag; failure
  detector `mark_dead` action; `self_fence` action gated on the
  `dead_after < self_fence_after` ordering; `Shard.fence_epoch` CAS on every
  commit.
- **D6.2** — Encode and pass M4-S1…M4-S4, M4-L1, M4-L2, COV-M4. M4-L1/L2 run in
  `liveness: nondeterministic` mode.
- **D6.3** — `formal/m3_sink_2pc.fizz`: `SinkConnector`, `ExternalSystem`,
  `Shard`, `CheckpointCoordinator`, `ControlPlane`, `ObjectStore`; three
  parameterized sub-models, one per `SinkIdempotencyProfile`; explicit
  duplicate-delivery injection; crash yield points before/between/during the 2PC
  steps.
- **D6.4** — Encode and pass M3-S1…M3-S4, M3-L1, COV-M3. Compose M3-S3 with M1's
  `cluster_committed` predicate (a sink commits only after the checkpoint is
  durable) — the single point where two models are composed.
- **D6.5** — Add a duplication-fault variant to the M1 model
  (`formal/m1_epoch_commit.fizz`) to confirm idempotent replay (M1-S5) holds
  under explicit message duplication, since duplication is not auto-injected.
- **D6.6** — Record findings; populate Section 3.7 M3/M4 rows; map each
  counterexample to a `BUGGIFY` site and a `SimRuntime` regression seed
  ([DESIGN.md §17.2](DESIGN.md), [§17.6](DESIGN.md)).

**Gate**: M3 and M4 specs green are preconditions for the Phase 6 exit criteria
(24-hour chaos: zero loss, zero duplicates; recovery within the 5 s/30 s/60 s
budgets). The mapping:

| Phase 6 `SimRuntime` obligation ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md)) | FizzBee model that justifies it |
|---|---|
| Every epoch-commit partial-failure permutation keeps the frontier monotonic and exactly-once intact | M1-S1…S5, M3-S1…S4 |
| 2PC sink crash points (pre-commit / between / commit) recover idempotently | M3-S4 (all three profiles) |
| Network-partition self-fencing: partitioned worker terminates before new owner commits | M4-S1, M4-S2 |
| Object-store brownout: 50-epoch blackout, zero loss/duplicates | M4-S4, M4-L2, M1-S5 |

### 4.4 Continuous Verification (Phase 6 onward)

Aligned with the [DESIGN.md §17.6](DESIGN.md) continuous-simulation soak and the
[NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 8 simulation CI
gate:

- **DC.1** — The `formal-verify` CI job runs the full spec suite on every PR
  touching coordination logic or `DESIGN.md`; a red model blocks merge.
- **DC.2** — Any change to a coordination protocol in `DESIGN.md` requires the
  corresponding `.fizz` model and the Section 3.6 mapping table to be updated in
  the same PR. CI fails if a coordination-crate change lands without a
  corresponding model touch, except for diffs confined to trailing inline
  `#[cfg(test)] mod tests` modules (enforced by a path-coupling check, analogous
  to the [DESIGN.md §17.2](DESIGN.md) `buggify!()`-review rule).
- **DC.3** — Every FizzBee counterexample is archived in `formal/findings.md`
  with its trace and its paired `SimRuntime` regression seed, and is replayed on
  every build forever ([DESIGN.md §17.6](DESIGN.md)).
- **DC.4** — Pre-release gate: re-run all specs with relaxed bounds
  (`NUM_WORKERS=3`, `NUM_SHARDS=3`, `MAX_EPOCH=4`) to widen coverage beyond the
  CI-fast minimums, mirroring the "scale to millions of seeds pre-release"
  discipline ([NEW_IMPLEMENTATION_PLAN.md](NEW_IMPLEMENTATION_PLAN.md) Phase 8).

### 4.5 Gate: M5 — Cold-Tier Exactly-Once Sink (Phase 12)

**Found stale by the 2026-07-11 formal-verification review**: this section
(§4) was never extended past Phase 6 even though M5 subsequently shipped
(`formal/m5_cold_tier_sink.fizz`, v0.43, ✅ Done) with full §3.5/§3.7/Appendix A
coverage — the narrative gate description below is added now to close that
gap.

M5 was modeled *before* any cold-tier sink code was written
([NEW_ROADMAP.md](NEW_ROADMAP.md) v0.43, per the binding v0.18 rule), alongside
closing DESIGN.md §17's three then-`UNMITIGATED` simulation fidelity gaps that
block cold-tier and Kafka exactly-once claims. Deliverables:
`formal/m5_cold_tier_sink.fizz` (safety M5-S1…S3, liveness M5-L1, COV-M5);
`partial_write_probability` added to `SimObjectStore`; paired runtime
`assert!`s in `rockstream-connectors` (§3.7 above). **Gate**: M5 spec green was
a precondition for v0.43's exit criteria (partial-write fault injection
recovers without duplicates); v0.44's cold-tier sink implementation depends on
this proof.

### 4.6 Gates: M7 — Control-Plane HA (Phase 12.5, ✅ Done, v0.45.2) and M6 — Shard Migration (Phase 13, ✅ Done, v0.46)

M7 (`formal/m7_control_plane_ha.fizz`, [NEW_ROADMAP.md](NEW_ROADMAP.md) v0.45.2)
reached a green CI-fast result (§3.8, §3.6 above; `formal/findings.md`) and
gated the v0.45.2 `rockstream-control` Raft implementation (S1–S3) per the
binding v0.18 "modeled before Rust code" rule; its detailed role/action
write-up and §3.7 mapping rows are the D-numbered deliverable for v0.45.2 and
are present above.

M6 (`formal/m6_shard_migration.fizz`, v0.46) is now green at CI-fast bounds and
gated the shipped shard-migration / worker-drain implementation in
`rockstream-control`, `rockstream-runtime`, and the new `rockstream cluster
workers drain <id>` CLI stub. Roles/actions, matching the v0.18 modeling
conventions:

- **`ControlPlane`** owns the `migration_state`, `bucket_map_version`,
  authoritative donor/recipient choice, timeout budgets, and the worker-drain
  queue; its actions are `PlanMigration`, `AdvanceState`, `AbortOnTimeout`,
  `MarkWorkerDraining`, and `CompleteDrain`.
- **`Shard`** (donor and recipient instances) owns the migrating bucket set and
  transitions through `SNAPSHOTTING`, `COPYING`, `DUAL_WRITING`,
  `CATCHING_UP`, `FENCING_OLD`, `CUTOVER`, `VERIFYING`, `GC_ELIGIBLE`, and
  `DONE`/`ABORTED`.
- **`Consumer`** is the ghost downstream-frontier tracker that blocks
  `GC_ELIGIBLE` until `consumer_frontier >= cutover_epoch` (M6-S3).
- **Worker-drain composition**: `BeginDrain` marks a worker
  `WorkerLifecycleState::Draining`, suppresses new placements structurally via
  `TopologyCatalog::healthy_workers()`, enqueues one migration per held shard,
  and transitions to `Decommissioned` once `shards_remaining == 0`.

The §3.7 mapping rows above are the D-numbered v0.46 deliverable: runtime
assertions pair M6-S1/M6-S3, the dual-write oracle test pairs M6-S2, the
durability tests cover the new persistent stores, and the seeded/TC drills are
the implementation mirror of the model's liveness/coverage claims.

### 4.7 Roadmap Summary

| RockStream phase | FizzBee deliverable | Models | Gate |
|---|---|---|---|
| Phase 0 | Toolchain, `formal/`, CI job, conventions | — | `make verify` green in CI |
| Phase 0→1 | `m1_epoch_commit.fizz` | M1 | Precondition for Phase 1 crash-replay exit |
| Phase 5 | `m2_frontier_agg.fizz` | M2 | Precondition for Phase 5 reordering/multi-rate exit |
| Phase 6 | `m4_self_fencing.fizz`, `m3_sink_2pc.fizz`, M1 duplication variant | M3, M4 | Precondition for Phase 6 chaos/exactly-once exit |
| Phase 6→8 | Continuous `formal-verify` + path-coupling | all | Pre-release relaxed-bounds sweep |
| Phase 12 | `m5_cold_tier_sink.fizz` (✅ Done, v0.43) | M5 | Precondition for v0.43/v0.44 cold-tier exactly-once exit |
| Phase 12.5 | `m7_control_plane_ha.fizz` (✅ Done, v0.45.2) | M7 | Precondition for v0.45.2 control-plane HA exit |
| Phase 13 | `m6_shard_migration.fizz` (✅ Done, v0.46) | M6 | Precondition for v0.46 shard-migration exit |
| Phase 17 | Mixed-version rolling-upgrade `SimRuntime` scenario (v0.56) — no new `.fizz` model: the version gate is a monotonic refuse-if-incompatible check, not a new distributed race | — | Precondition for the v0.56 rolling-upgrade / disaster-recovery exit; the relaxed-bounds sweep is re-run at the v0.59 RC1 gate |

---

## Appendix A: Spec File Inventory

| File | Models | Roles | Primary invariants | DESIGN.md anchor |
|---|---|---|---|---|
| `formal/m1_epoch_commit.fizz` | M1 | `Worker`, `Shard`, `ObjectStore`, `ControlPlane` | M1-S1…S5, M1-L1 | §8.4, §9 |
| `formal/m2_frontier_agg.fizz` | M2 | `Shard`, `FrontierAggregator`, `ObjectStore`, `ControlPlane` | M2-S1…S4, M2-L1…L2 | §3.2, §8.3–§8.6 |
| `formal/m3_sink_2pc.fizz` | M3 | `SinkConnector`, `ExternalSystem`, `Shard`, `CheckpointCoordinator`, `ControlPlane`, `ObjectStore` | M3-S1…S4, M3-L1 | §11.2, §11.4 |
| `formal/m4_self_fencing.fizz` | M4 | `Worker`, `Shard`, `ControlPlane`, `ObjectStore` | M4-S1…S4, M4-L1…L2 | §10.4, §11.5, §11.6, §11.7 |
| `formal/m5_cold_tier_sink.fizz` | M5 | `SinkConnector`, `ExternalObjectStore`, `Shard`, `ControlPlane`, `CheckpointCoordinator` | M5-S1…S3, M5-L1 | §11.4, §17.8 gap 1 |
| `formal/m7_control_plane_ha.fizz` | M7 | `ControlNode` | M7-S1…S3, M7-L1 | §3 (Three Logical Tiers, Tier 3 Raft bootstrap) |
| `formal/conventions.md` | — | — | role/durability/bounds conventions | §2 of this doc |
| `formal/findings.md` | — | — | counterexample log + regression-seed map | §17.6 |

---

## Appendix B: FizzBee Construct Reference

Quick reference for the FizzBee constructs this plan relies on, with their
RockStream usage. (Sourced from the FizzBee design-verification tutorials.)

| Construct | Semantics | RockStream usage |
|---|---|---|
| `role X:` / `action Init:` | Stateful actor with initializer; state via `self`. | One role per topology component (Section 2.1). |
| `atomic` block/action | Single indivisible state transition (no yield). | Wrap non-interesting sub-steps to bound the state space (Section 2.3). |
| `serial` / non-atomic action | Multiple transitions with yield points; FizzBee injects crash/drop at each. | Model RPC + durable-write boundaries where faults matter. |
| `func` | Callable method on a role; message passing is a function call. | Cross-role messages (lease grant, frontier report, pre-commit). |
| `Channel(ordering=, delivery=, blocking=)` | Typed message channel. | Per-edge delivery semantics (Section 2.3 A). |
| `@state(ephemeral=/durable=)` | Marks role state lost vs. retained on process crash. | Worker-ephemeral / Shard-durable split (Section 2.2). |
| `always assertion` | Safety invariant over all reachable states. | All `*-S*` invariants (Section 3). |
| `always eventually assertion` | Recurrence liveness. | `*-L*` progress invariants. |
| `eventually always assertion` | Stability. | M4-L2 brownout-recovery stability. |
| `exists assertion` | At least one timeline reaches a state. | COV-M* coverage guards (Section 3.5). |
| `fair` / `fair<strong>` | Weak/strong action fairness (per role instance). | Liveness preconditions. |
| `fair any` | Fair non-deterministic choice. | Fair selection of shard/worker to make progress. |
| `liveness: nondeterministic` | Non-deterministic model-checker mode. | Leader-election / failover liveness (M2-L*, M4-L*). |
| `options.max_actions` / `max_concurrent_actions` | Exploration-depth bounds. | State-space budget per spec (Section 2.3). |
| Symmetry reduction | Collapse interchangeable role permutations. | Symmetric `Shard` / `FrontierAggregator` instances. |

> **Note on FizzBee maturity.** Channels are marked work-in-progress in the
> FizzBee docs. Where channel semantics are insufficient or unstable, specs fall
> back to the explicit-collections message-passing model
> ([FizzBee msg-delivery-guarantees](https://fizzbee.io/design/tutorials/msg-delivery-guarantees/)),
> which is the more established mechanism and is mandatory for M2's
> reordering proof regardless. Test harness and durability assertions align with v0.64.

## v0.72 bounded adaptive epoch windows (issue #134)

The in-memory epoch compactor may adjust only the time when a logical epoch is
eligible for its existing flush path. It must not change the epoch's identity,
reorder dependencies, or replace the durability/acknowledgement transition.

Model refinement obligations:

- Reject zero, reversed, or out-of-range lower/upper startup bounds.
- The chosen window is always inside the validated closed interval. Four
  inputs are required: ingest rows/s, observed durable-commit latency, state
  pressure, and target committed-result freshness.
- Reserve the observed durable commit time before selecting an epoch window.
  If the target cannot fit the minimum epoch window plus commit time, expose
  an explicit infeasible decision instead of claiming the target was met.
- Adaptation can change when work becomes flush-eligible but not its rows,
  signed weights, epoch number, ordering, or durable acknowledgement.
- Commit failure, retries, restart, competing workload fairness, queue bounds,
  and independent result correctness still require separate integrated proof.

The source-level decision and live-expiration regressions are in
`crates/rockstream-runtime/tests/v072_adaptive_epoch_tests.rs`. They validate
this local transition, **not** the full #134 durable/fair scheduling contract.

## v0.72 worker-budget admission and cancellation ownership (issue #133)

The worker quota changes refine the resource-ownership transition used by
the control/data-plane models. They do not change the durable epoch or
lease-fencing protocol, and this note is **not** a formal proof or v0.72
acceptance verdict.

The resource ledger abstraction for future FizzBee refinement is:

- **Admit:** under the worker hard bound (including documented allocator
  overhead), reserve one global byte total atomically before publishing
  category ownership. Admission must reject rather than wrap arithmetic or
  consume protected foreground capacity for background work.
- **Release:** each acquired permit releases exactly its charged category and
  workload *generation*. A stale permit may not decrement a replacement
  workload that happens to reuse its identifier.
- **Waiter:** increment the bounded waiter count before waiting; cancellation,
  disconnect, timeout and success drop the same owning guard exactly once.
  A rejected waiter does not own a decrement.
- **Shared cache:** charge at most once after successful reservation; a failed
  reservation leaves initialization retryable.
- **Safety oracle:** after every quiescent transition, the global reserved total
  equals the sum of category reservations, no counter underflows, all admitted
  bytes fit the hard envelope, and cancelled work holds no waiter reservation.

These transitions are exercised by
`crates/rockstream-types/tests/v072_worker_budget_tests.rs` and
`crates/rockstream-runtime/tests/v072_quota_lifecycle.rs`. Subsequent
modeling must include shard-removal/restart cleanup, quota propagation, and
fair competing-workload liveness before v0.72 can claim integrated proof.

## v0.72 exchange row-credit fast admission (issue #134)

`FlowController::acquire_credit` now attempts its existing channel-lock
reservation before accessing or creating the per-key notifier. This preserves
the same credit transition while eliminating waiter bookkeeping on the
immediate-admission path; it does **not** alter epoch order, the shard lease,
acknowledgement identity, or durable commit semantics.

The protocol transitions for subsequent FizzBee refinement are:

- **Fast admission:** while holding the channel state lock, grant only if
  `available_rows >= requested_rows`. Subtract once and add exactly the same
  count to `rows_in_flight`. A failed attempt performs neither mutation and
  does not register a waiter. Oversized requests reject before creating state.
- **Waiter registration:** on insufficient credit, find/create the per-key
  notifier, enable the notification future, then **recheck** channel credits
  under the same lock. An ACK racing with registration must either expose
  available credits to that recheck or notify an enabled waiter.
- **Release:** an acknowledged row reservation returns at most its recorded
  credit to the same channel, preserving the hard window. Aborted waiters do
  not consume credits or leave phantom in-flight reservations.
- **Teardown:** concurrent exchange destruction must not strand pending work
  or allow stale acknowledgements to grant a different exchange credit.

Three regression tests in `crates/rockstream-runtime/src/exchange/flow_control.rs`
check the uncontended ledger, waiter ACK race, and pre-admission rejection.
The repository's frozen exchange-flow performance gate must still be measured
and pass; these unit tests and this transition mapping are **not** formal
model checking or complete #134/#132 capacity qualification.

## v0.72 practical shard-placement balancing (issue #134)

`ShardScheduler::assign_initial_shards` and worker-loss reassignment now
count existing live leases and
each assignment completed in a batch, choosing among the *least-loaded
compatible* healthy workers and retaining the existing capacity-headroom
tie-break. Reusing an already healthy compatible shard lease remains a no-op.
This changes only initial placement preference, not the coordination protocol:
leader gating, a unique lease holder, fencing-token generation and worker-loss
reassignment remain owned by the existing shard lease/raft models. Existing
`crates/rockstream-control/src/scheduler.rs` tests exercise placement across
multiple workers, pre-existing leases and fencing stability. Placement counts
are advisory; they are not a global memory reservation, throughput guarantee
or proof of starvation freedom under sustained workload contention.

## v0.72 bounded local SELECT scans (issue #135)

The local gateway's ordinary `SELECT FROM` storage read now uses the
existing bounded `ShardDb::scan_prefix_bounded` producer instead of eagerly
materializing an unlimited `scan_prefix` result. Storage returns the same
logical keys for formats v1/v2/v3; the v3 dispatch condition is restored to
match the existing unbounded and paginated reads. Over-budget scans carry an
explicit truncation marker; the gateway rejects such results before encoding
any rows. Injected storage failures continue to propagate instead of being
interpreted as empty scans. This is a **read-only resource admission** change:
it does not change shard lease ownership, fencing, commit ordering, durable
acknowledgements, or the M1–M7 coordination protocol. Unit regressions cover
complete/truncated/row-over-budget responses and v3 logical-key/failure behavior.

## v0.72 CLI checkpoint export integrity (#221)

The CLI backup operation selects one committed control checkpoint and must enumerate its required immutable shard manifest, WAL and SST objects before exporting. A merely visible-prefix inventory is insufficient: missing referenced shard storage must fail with a checkpoint-integrity error and must not create a terminal success marker. The management and CLI export paths now share the existing checkpoint-aware inventory; this does not alter M3 cluster checkpoint durability, lease fencing or the committed checkpoint itself. Concrete coverage: `cli_prefix_export_rejects_missing_committed_shard_objects_before_success` deletes a real checkpointed shard before CLI export and requires failure without a commit marker; `lfs_export_restore_fresh_cluster_is_bit_identical` preserves the positive committed state recovery contract. Checkpoint-export error-code aliasing has been corrected: RS-3613 identifies export-in-progress and RS-3614 identifies export/restore failure; RS-5035 remains the cataloged skew-SLO error. This is an operator diagnostics change, not a new checkpoint durability claim.

## Raft heartbeat lease age bounding (#351)

`RaftControlGroup` bounds leader authority by the initiation timestamp (`round_started_at`) of each heartbeat round rather than the response completion timestamp. A delayed quorum acknowledgement whose round began more than `ELECTION_TIMEOUT_MIN` ago cannot refresh `last_quorum_ack`, and the leader steps down when no fresh majority proof remains. This tightens local leader self-fencing to match the M4 monotonic fencing contract without changing durable Raft term/vote persistence or shard lease token monotonicity.

## Consistent control manifest selection during checkpoint export (#352)

`CheckpointExporter` pins the control-plane SlateDB manifest that was visible when the selected `ClusterCheckpoint` was loaded rather than copying a newer control manifest that commits mid-inventory. This ensures the exported control manifest and shard object inventory represent a single consistent committed checkpoint cut under M3 recovery.

## Durable skew-routing epoch boundary (#403)

The source router now persists the input digest, immutable shard assignment,
and concrete operand admission before dispatch. A pending routing generation
cannot be replaced by a different request. The completed generation and its
point-ledger mutations are one durable batch, published only after every
participant acknowledges an application commit. Replaying an unfinished epoch
therefore preserves assignment while the existing M1 execution digests prevent
double application. These routing decisions do not grant new lease authority;
M4 storage fencing and the M6 ownership handoff still govern writers.

The additional concrete checks are `prepare_replay_and_finish_preserve_exact_generation_and_point_state`,
`pending_routing_survives_reopen_and_rejects_a_different_replay`,
`promotion_uses_four_workers_and_canonical_epoch_output_matches_unsplit_retractions`,
and `inadmissible_hot_key_stays_on_canonical_owner_and_is_explained` in
`rockstream-runtime`. These are implementation checks, not a claim that the
existing FizzBee models include a new routing-journal liveness proof.

Direct gateway capabilities bind each routing mutation to the authorized
workload, source, request ID, epoch, original input digest, and exact shard
lease membership. Partial and final batches are transformed subsets, so their
source/request scope is checked while the journal retains the original input
digest. A workload admission read guard lasts through the execution receipt;
replacement installation takes its write guard before checking every local
execution gate and pending durable journal. Waiting commands revalidate expiry
after admission. This prevents a pre-expiry queued command from appearing
after a replacement's idle check.

Completed retries reissue `Finish` so a fresh control reservation can be
released. Successful completion revokes matching capabilities; a failed grant
installation revokes only that attempt ID, preserving earlier retry grants.
Denials use the existing bounded, durably acknowledged security audit transport
and include only fixed-size frame identifiers. The concrete tests
`routing_mutations_require_exact_authorized_input_and_membership`,
`replacement_drains_admitted_commands_and_waiters_revalidate_expiry`,
`direct_grant_installation_checks_durable_pending_after_draining_execution`,
`rollback_revokes_only_attempted_grant_and_completion_releases_the_workload`,
and `direct_epoch_denial_audit_is_bounded_and_waits_for_durable_receipt` cover
these adapter obligations. No new FizzBee proof of async lock fairness or
capability transport delivery is claimed.

## Bounded pgoutput transport and streaming transaction decoding (#349)

`PostgresCdcSource` bounds in-memory binary `COPY OUT` transport frames and decodes active transactions incrementally rather than re-decoding the entire buffered transaction on every event poll. This is a connector transport and memory-bounding optimization that preserves the M1/M3 source checkpoint LSN frontier, transaction boundary atomicity, and restart replay semantics.

## Explicit idle drain admission and durable anchor barrier (#403)

An explicit worker drain may propose an idle-boundary `MigrateShard` without a
new source epoch. It does not advance or synthesize a committed frontier. The
canonical executor atomically checks current leases, source/direct admissions,
read waiters and readiness while installing its handoff marker. New admissions
observe the same mutex and cannot cross the marker. Each affected workload's
current durable anchor must then acknowledge empty owned/routing pending
journals under the execution gate; an expired in-memory capability is not an
empty-journal proof. Donor closure holds all local execution gates, invalidates
queued references, and then uses the existing close/lease-CAS/open/ready
sequence. These are additional guards on the existing M4 handoff transition,
not new lease authority. Regression tests check exact durable idle requests,
blocked admissions, old-fence preservation, and both pending-journal failures.
