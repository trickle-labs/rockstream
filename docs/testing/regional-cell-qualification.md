# Regional cell qualification contract (issue #407)

Status: **proposed, not qualified**. This is not a deployment recommendation or
release sign-off. The scoped coordinator is an opt-in control-service primitive;
the standard worker, CLI, and query paths still use their existing progress
protocol. No production configuration is switched to scoped mode by this change.

## Consistency boundary

Use a database as the initial conservative consistency scope. All sources that
can participate in the same upstream transaction, and their dependent views,
must share a scope; a database or tenant name alone is not evidence that two
sources are independent. Do not admit cross-database dependencies or cross-scope
ad-hoc queries until the catalog can prove a common consistency scope or an
explicit consistent-snapshot protocol exists. An unknown, stale, or mixed scope
identity is rejected by the coordinator with RS-8004. An absent frontier means
no completeness, not epoch zero.

The new fixed-membership registry routes versioned reports only to explicitly
configured ADR 0005 scopes. Duplicate shard ownership, duplicate scope identities,
and excessive registry sizes fail closed. The registry's 1,024-scope and
100,000-total-shard limits are implementation memory bounds, **not tested
regional-cell capacity**. Each scope has its own meet and generation. A scope
observation cannot be used as the legacy global exchange-GC watermark. Scope
status identifies missing reports or the minimum-epoch shards, not the cause
of their lag.

Before enabling this path in production, the durable catalog and assignment
authority must derive and persist membership/generation, distribute it to
workers, and coordinate lifecycle changes, lease/incarnation fencing and restart
replay. Workers must report the exclusive durable boundary and apply scoped GC
only to the applicable exchange state. The gateway must resolve every relation
in a statement/transaction to its authoritative scope and enforce the returned
frontier as a read fence (including joins, prepared statements and scatter
reads). The in-memory common-frontier API does not itself enforce SQL visibility
or PostgreSQL multi-table transaction atomicity.

## Reference topology to qualify

A candidate single-region cell spans exactly three availability zones (AZs).
The renderable Helm profile is
[`values-regional-cell.yaml`](../../deploy/helm/rockstream/values-regional-cell.yaml);
it requires Kubernetes 1.30 or newer for `minDomains: 3`, an existing
`rockstream-objectstore` Secret, and nodes labeled with
`topology.kubernetes.io/zone`. It fixes role replica counts and hard-spreads
pods across at least three eligible zones:

| Role | Candidate size | Placement | Capacity after one AZ is lost |
| --- | --- | --- | --- |
| Control | 3 | 1 per AZ | 2, quorum |
| Maintenance workers | 6 | 2 per AZ | 4 |
| Stateless gateways | 3 | 1 per AZ | 2 |
| Dedicated compactors | 0 | disabled for initial qualification | not applicable |

Reserve at least one third of homogeneous worker and gateway capacity: the
admitted workload must fit within four workers and two gateways, including
recovery/redistribution overhead, without relying on replacement nodes in the
lost AZ. The six worker and three gateway replicas leave four workers and two
gateways after one AZ loss. The profile disables autoscaling so it cannot
exceed these proposed replica bounds. These are proposed topology and
admission targets, not measured throughput, tenant count, shard count, RTO or
freshness SLO. Establish workload ceilings under sustained load before
publication. If capacities differ, use the smallest surviving capacity over
all three possible AZ losses instead of a percentage. Keep autoscaling bounded
by the tested envelope.

Use a dedicated regional object-store bucket (or independently authorized
cell namespace), encryption and per-cell credentials. A tenant and every
connected dependency graph stay in one cell. No cross-region active-active
consensus. Require hard AZ placement, isolated cell identities and namespaces,
per-tenant storage/cache/CPU/memory admission, and a verified control peer list
before deploying. The existing minimal Helm chart is not evidence of this
configuration; it does not by itself establish these invariants.

## Required candidate qualification

Retain immutable candidate commit/image digests, topology and configuration
(without secrets), workload inputs, fault times, SQL oracle results, latency and
freshness distributions per tenant, capacity and resource high-water marks,
checkpoint manifests and restore timings. Run each AZ loss separately; include
failover, sustained degraded capacity and restoration of the original AZ.

| Acceptance criterion | Required evidence | Current status |
| --- | --- | --- |
| R1 | Independent workloads under active ingestion; stall or skew B, verify A's query freshness SLO and exact results | Coordinator regression tests added; production integration and SLO run outstanding |
| R2 | Concurrent PostgreSQL multi-table transaction and joined-view reads; cross-scope SQL rejected | Common-frontier guard tests added; CDC and SQL-path verification outstanding |
| R3 | Render and deploy three-AZ topology; measure maximum admitted load with one AZ unavailable | Helm profile renders hard three-zone placement and fixed replica bounds; local FizzBee model checks stalled-scope progress; no multi-AZ deployment or capacity measurement |
| R4 | Saturate CPU, memory, storage and cache for one tenant; verify sibling SLO, authorization, prefix and fault-domain isolation | Outstanding |
| R5 | Under load rotate internal mTLS trust/leaf certificates and connector secrets, revoke prior credentials, roll N/N+1 with incompatible versions rejected; restore newest independently verified complete generation to a clean cell | Outstanding; security prerequisites #301–#304, #306–#307 remain open at review |
| R6 | Identify blocked views, limiting operator/shard/resource, whether scaling helps and independently restorable generation via authenticated CLI/metrics | In-memory limiting shard status added; CLI/metrics, resource attribution and restore diagnostics outstanding |

Do not close #407 based on this document or coordinator tests. Require the
real-process and real fault-domain evidence, including all security
prerequisites, before qualifying a regional cell.

The local checks are `fizz formal/m8_scoped_frontier.fizz` and
`bash scripts/smoke-test-k8s-helm.sh`. They validate the scope-isolation model
and rendered chart contract only; they do not emulate Kubernetes scheduling,
AZ failure, production capacity, live credential rotation, or clean-cell DR.
