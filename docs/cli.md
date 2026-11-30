# RockStream CLI Reference

This compatibility URL is retained for existing links. The canonical manifest-generated reference is [CLI reference](reference/cli.md).

## Secret handling

Support bundles contain sanitized metadata and audit events only. Secret
payloads are envelope-encrypted in the catalog and are not included in CLI
output, `SHOW SECRETS`, errors, or generated support bundles.

## Security audit history

Connect to the PGWire endpoint as an authorized principal and run:

```sql
SHOW SECURITY AUDIT FROM 1798761600000 TO 1798848000000 LIMIT 100;
```

The optional inclusive time bounds use epoch milliseconds. Results are ordered
by `(timestamp_ms, event_id)` and include a `cursor` column. Continue with
`AFTER <cursor>` using the last row's cursor; `AFTER` is exclusive. The default
page size is 100 rows and the maximum is 500. The current `security.audit.read`
grant is checked on every request. See [security](security.md#audit-trail) for
retention, storage-full behavior, and how live pagination handles concurrent
history growth.

RockStream ships as a **single binary** named `rockstream`. Every node role is a
flag on this one binary — there is no separate server, worker, or gateway
executable. `main` is always runnable through it.

All inspection subcommands support human-readable tabular text output by default
and structured `--json` output for automated tooling.

## Synopsis

```bash
rockstream --help
rockstream --version
rockstream [--json] [--control <url>] [--storage-dir <dir>] [--identity-user <name>] [--identity-role <role>] <command>
```

## Global Options

| Option | Default | Description |
|---|---|---|
| `--output <format>` | `text` | Output format: `text` or `json`. |
| `--json` | `false` | Backwards-compatible alias for `--output json`. |
| `--control <url>` | — | Control service URL for cluster and shard inspection. |
| `--storage-dir <dir>` | `.` | Local storage directory for reading checkpoints and audit logs. |
| `--identity-user <name>` | `rockstream` | Identity label used by legacy local CLI adapters; it does not identify a management API principal. |
| `--identity-role <role>` | `viewer` | Legacy local role request; it does not authenticate or authorize a management API request. |
| `--tls-ca-cert-path <path>` | — | Path to CA root certificate bundle for internal mTLS. |
| `--tls-cert-path <path>` | — | Path to client/node X.509 certificate for internal mTLS. |
| `--tls-key-path <path>` | — | Path to client/node private key for internal mTLS. |
| `--internal-tls-ca-cert-path <path>` | — | Alias for `--tls-ca-cert-path`. |
| `--internal-tls-cert-path <path>` | — | Alias for `--tls-cert-path`. |
| `--internal-tls-key-path <path>` | — | Alias for `--tls-key-path`. |

Management API commands require `--tls-ca-cert-path`, `--tls-cert-path`, and
`--tls-key-path` (or their `--internal-tls-*` aliases). The server maps the
client certificate fingerprint to an enabled principal in the durable security
catalog and checks that principal's current grants for each action. The
`--identity-user` and `--identity-role` values do not grant management access. The management API uses the principal mapped from the client certificate.

---

## Commands

### `rockstream start`

Starts a RockStream node.

**Options**

| Option | Required | Default | Description |
|---|---|---|---|
| `--storage <dir>` | yes | — | Local storage directory for node state and artifacts. Created if missing. |
| `--role <role>` | no | `all` | Node role. One of `all`, `control`, `worker`, `gateway`, `frontier`. An unrecognised role, or a role requiring `--control` when it is omitted, is rejected with `RS-0002`. |
| `--control <url>` | no (required for `worker`/`frontier`) | — | Control service URL. Required for the `worker` and `frontier` roles; omitting it is rejected with `RS-0002`. |
| `--auth <mode>` | no | `off` | Authentication mode. `off` is loopback-only; use `scram`, `oidc`, or `mtls` for remote listeners. SCRAM requires an enabled durable login; MD5 is rejected. |
| `--host-id <id>` | no | — | Stable same-host identity advertised during worker registration. |
| `--availability-zone <az>` | no | — | Availability zone advertised during worker registration. |
| `--metrics-addr <addr>` | no | — | Metrics HTTP server listen address. |
| `--listen <addr>` | no | `127.0.0.1:5432` | PostgreSQL wire gateway listen address. With `--auth off`, non-loopback addresses are rejected with `RS-0002`. Activates the live gateway server for the `gateway` and `all` roles. |
| `--webhook-listen <addr>` | no | — | Independent HTTP listener for webhook ingestion. |
| `--raft-peers <list>` | no | — | Comma-separated list of the other control nodes in this node's Raft group, `id@host:port,id@host:port`. Only meaningful for `--role=control`. |
| `--raft-node-id <id>` | no (required with `--raft-peers`) | — | This node's id within its Raft group. |
| `--raft-bind <addr>` | no (required with `--raft-peers`) | — | Address this node's Raft peer-RPC listener binds to. |
| `--raft-bootstrap` | no | `false` | Start an election immediately on boot rather than waiting out a randomized timeout. Exactly one node in a freshly-bootstrapped Raft group should set this. |
| `--daemon` | no | `false` | Run the `control` role as a real long-lived daemon that blocks on SIGTERM / Ctrl-C. Only meaningful for `--role=control`. |
| `--control-bind <addr>` | no | `127.0.0.1:8000` | Overrides the address the control-plane's worker-facing `ControlService` TCP listener binds to. |
| `--control-shared-storage <dir>` | no | — | Directory for state shared across control nodes in this node's Raft group. |
| `--query-time-shard-dir <dir>` | no | — | Root directory of a non-local shard included in every query-time scatter read. |

For a connected authenticated gateway, configure `node.deployment_id` and
`auth.actor_assertion_signing_key_path`; configure the same deployment ID and
matching `auth.actor_assertion_public_key_path` on control. The gateway also
requires internal mTLS. See [security configuration](security.md) for key
distribution and assertion behavior.

---

### `rockstream view`

Inspect and control materialized view lifecycle, query contents, and subscribe to change streams.

- `rockstream view list` — List all registered materialized views and their current execution state.
- `rockstream view show <name>` — Show detailed view metadata, including definition query, assigned workload, and freshness SLO.
- `rockstream view status [<name>]` — Show view lifecycle, freshness SLO, memory limits, per-stage lag breakdown (`source_lag_ms`, `decode_lag_ms`, `compute_lag_ms`, `alignment_lag_ms`, `sink_lag_ms`, `spill_lag_ms`, `storage_pressure_ms`, `total_lag_ms`), and explainability fields (`degradation_reason`, `reason_code`, `dominant_contributor`, `progress_phase`, `bytes_remaining`, `rows_remaining`, `estimated_remaining_ms`).
- `rockstream view pause <name> [--yes]` — Pause view maintenance and execution.
- `rockstream view resume <name>` — Resume execution for a paused view.
- `rockstream view query <name> [--limit <n>]` — Query current view contents with optional row limit.
- `rockstream view subscribe <name> [--from-epoch <n>] [--snapshot]` — Subscribe to real-time view change stream.

---

### `rockstream source`

Inspect and control streaming ingestion sources and connectors.

- `rockstream source list` — List all configured ingestion sources, connector types, and statuses.
- `rockstream source show <name>` — Show detailed source configuration, connector options, offsets, and ingest lag.
- `rockstream source pause <name>` — Pause ingestion on a streaming source connector.
- `rockstream source resume <name>` — Resume ingestion on a paused streaming source connector.
- `rockstream source drop <name> [--yes]` — Drop an ingestion source connector.

---

### `rockstream project`

Scaffold, apply, and verify RockStream streaming projects.

- `rockstream project new <name> [--template <local|postgres-cdc|kafka>] [--dir <dir>] [--force]` — Scaffold a new project. The `postgres-cdc` template generates an executable PostgreSQL CDC ingestion project with docker-compose logical replication environment, canonical source DDL, schema, queries, and verification script. The `kafka` template generates a real broker-provisioned streaming ingestion project with Redpanda/Kafka docker-compose, canonical source DDL, schema, query verification scripts, and event generator.
- `rockstream project apply [--dir <dir>] [--endpoint <addr>]` — Apply project schema and source definitions against a running gateway.
- `rockstream project verify [--dir <dir>] [--endpoint <addr>] [--timeout <sec>]` — Verify maintained materialized views against expected query results.

---

### `rockstream schema`

Inspect schemas and create or drop schema tables.

- `rockstream schema list` — List all tables and views in the active schema.
- `rockstream schema show <name>` — Show column names, types, and nullability for a table or view.
- `rockstream schema create <name> [--columns <spec>]` — Create a new table schema with optional column specifications.
- `rockstream schema drop <name> [--yes]` — Drop a schema table.

---

### `rockstream workload`

Manage workload definitions, priority scheduling, and resource limits.

- `rockstream workload list` — List all defined workloads, priorities, and assigned view counts.
- `rockstream workload show <name>` — Show workload detail, memory limits, freshness SLOs, and assigned views.
- `rockstream workload create <name> [--priority <n>] [--freshness-slo-ms <ms>] [--memory-limit <bytes>] [--max-parallelism <n>]` — Create a new workload definition.
- `rockstream workload alter <name> [--priority <n>] [--freshness-slo-ms <ms>] [--memory-limit <bytes>] [--max-parallelism <n>]` — Alter workload configuration and resource constraints.
- `rockstream workload drop <name> [--yes]` — Drop a workload (refused if views are assigned).

---

### `rockstream cluster`

Inspect cluster state, quotas, and worker fleet.

- `rockstream cluster status` — Show cluster leadership, active/healthy worker counts, and engine version.
- `rockstream cluster quotas` — Show total memory budgets, used memory, and parallelism limits.
- `rockstream cluster workers list` — List all registered workers, addresses, availability zones, and health.
- `rockstream cluster workers status [<worker_id>]` — Show detailed worker status, capacity headroom, and lifecycle state.
- `rockstream cluster workers drain <worker_id> [--control <addr>] [--idempotency-key <uuid>] [--yes]` — Signal a worker to drain shard assignments before shutdown.

---

### `rockstream shard`

Inspect shard lease ownership and key ranges, and trigger shard migrations.

- `rockstream shard list` — List all shards, lease tokens, owner workers, and active key ranges.
- `rockstream shard migrate <shard_id> --to <worker_id> [--idempotency-key <uuid>] [--yes]` — Migrate a shard lease and state to another worker.

For management drain, migration, and backup operations, RockStream prints `Idempotency-Key: <key>` to stderr before submitting the request. The key is also the operation ID, so after a lost response, retry with the same `--idempotency-key <key>` or inspect it with `rockstream admin operation show <key>`.

Management mutations accept `--idempotency-key <UUID>`. Backup creation requires `--management`; without it the local CLI path fails closed with `RS-2400`. Backup inspect and verify remain local file checks. `admin restore` is unavailable until an authenticated restore endpoint exists. If a backup-creation response is lost, repeat the command with the same key, then reconcile with `rockstream admin operation show <UUID>`; the key is also the operation ID.

---

### `rockstream checkpoint`

The checkpoint commands are currently unavailable: the management protocol does not expose authenticated
checkpoint operations, and `--identity-role` is only a local compatibility
label, not proof of authority. Both the top-level and `admin checkpoint`
routes fail with `RS-2400` without reading or writing checkpoint storage.

- `rockstream checkpoint list` — List all durable checkpoints, creation timestamps, and shard counts.
- `rockstream checkpoint export --destination <file://...|s3://...>` — Export the latest M3-committed checkpoint and its immutable object inventory.
- `rockstream checkpoint restore --source <file://...|s3://...> --storage <file://...|s3://...> --yes` — Verify a committed export and restore it into fresh storage. The target bootstrap pointer is published last.

The legacy local implementation is not exposed by the CLI because a caller-
selected Admin role cannot authorize checkpoint access. Use only a future
authenticated management endpoint when one is available; the disaster-recovery
runbook records the current limitation.

---

### `rockstream support`

The legacy local `support bundle` and `support diagnose` commands fail closed
with `RS-2400` because their caller-asserted identity cannot authorize support
data access. Generate and download actor- and scope-bound artifacts through the
authenticated management API instead.

- `rockstream support bundle [--view <name>] [--since <duration>] [--out <path>]` — Unavailable without authenticated support authorization.
- `rockstream support diagnose (--code <RS-XXXX> | --correlation-id <uuid>) [--out <path>]` — Unavailable without authenticated diagnostic authorization.
- `rockstream --management <addr> support artifact create [--node-id <id>] [--idempotency-key <uuid>]` — Create a sanitized cluster- or node-scoped artifact through the authenticated management API. The client prints its idempotency UUID before sending the request; reuse that UUID to retry or reconcile.
- `rockstream --management <addr> support artifact download <opaque-id> --out <path>` — Download the artifact to a local file while it remains available.

Creation requires current `SupportGenerate` authority on the requested scope.
Downloads require the creating principal, artifact-download authority, and
current authority on the artifact's original scope. Opaque IDs expire after 10
minutes; each artifact is limited to 10 MiB, and each deployment rejects new
generation at 2,048 artifacts or 100 MiB rather than evicting unexpired data.
Expired and orphaned data is cleaned within 60 seconds. Artifact operations are
disabled when the object store lacks atomic conditional writes, and startup
fails closed before listeners open if it cannot list artifacts for recovery.
See the [security guide](security.md) for audit and storage recovery details.

---

### `rockstream resource`

Inspect memory, state, and cost across views, workloads, and the cluster.

- `rockstream resource usage [--workload=<name>]` — Show per-view memory, state bytes, and estimated hourly cost (optionally filtered by workload).
- `rockstream resource cluster` — Show aggregate cluster-wide view counts, workload counts, memory, state bytes, and estimated cost.

---

### `rockstream schema-evolution`

Inspect online schema evolution versions and history.

- `rockstream schema-evolution status` — Show current version, synchronization status, and pending schema alterations.
- `rockstream schema-evolution history` — Show the historical ledger of schema alterations and applied timestamps.

---

### `rockstream audit`

Local `audit tail` and `audit query` fail closed with `RS-2400`; their JSONL
reader is not scoped to a durable principal. For authorized retained security
history, use an authenticated pgwire client with `SHOW SECURITY AUDIT`.

- `rockstream audit tail [--max=<n>]` — Unavailable for local audit logs.
- `rockstream audit query [--filter=<pattern>] [--max=<n>]` — Unavailable for local audit logs.

---

### `rockstream explain`

Inspect the compiled incremental operator plan without deploying.

- `rockstream explain <view>` — Print the annotated `PlanNode` operator tree for a registered view.
- `rockstream explain <view> --estimate` — Print static state memory and epoch throughput estimates for a view.
- `rockstream explain <view> --op-ids` — Print stable Operator IDs and addressability for intermediate pipeline state.

---

### `rockstream sql`

Offline SQL compilation and lowering inspection.

- `rockstream sql "<query>"` — Parse and lower a raw SQL query into an incremental execution plan without creating or deploying a view.

---

### `rockstream debug`

Low-level debugging and intermediate arrangement state inspection.

- `rockstream debug arrangement <view> <op_id> <key> [--epoch=N]` — Inspect intermediate arrangement Z-set state, weight, and key bytes for an operator at a current or historical epoch.

---

### `rockstream demo`

Runs an embedded zero-external-dependency demonstration scenario proving PostgreSQL DDL, DML, and incremental materialized view maintenance over pgwire.

- `rockstream demo [--scenario <orders>] [--storage <dir>] [--listen <addr>] [--keep] [--step-delay-ms <ms>]`

---

### `rockstream doctor`

Runs non-destructive bounded diagnostic checks probing binary candidate identity, configuration validity, system host limits, storage accessibility, control plane connectivity, and gateway reachability.

- `rockstream doctor [--config <path>] [--storage <path-or-url>] [--control <url>] [--gateway <host:port>] [--deep] [--include-docker] [--timeout <secs>]`

---

### `rockstream config`

Configuration inspection and validation commands.

- `rockstream config validate [--file <path>] [--strict] [--check-files]` — Validate syntax, unknown keys, and semantic parameter bounds.
- `rockstream config print-effective [--file <path>] [--show-origins]` — Print resolved configuration from defaults, config file, environment, and CLI flags with origin annotations.

---

### `rockstream completions`

Generates shell completion scripts directly to stdout.

- `rockstream completions <bash|zsh|fish>`

---

## Exit codes

| Exit code | Meaning |
|---|---|
| `0` | Command completed successfully. |
| `1` / non-zero | Command failed. An `RS-XXXX` error code and actionable guidance are printed to stderr. |

## Error codes

| Code | Meaning | Next steps |
|---|---|---|
| `RS-0002` | Invalid CLI arguments, unrecognized node role, or missing required flag. | Check `rockstream --help` for expected flags and valid options. |
| `RS-0003` | Storage or I/O error accessing disk or object storage. | Verify storage path permissions and available disk space. |
| `RS-0004` | Unreachable control plane. | Verify the `--control` service URL and ensure the control node is active. |
| `RS-0005` | Destructive command confirmation required. | Pass `--yes` for script execution or answer `y` at the interactive confirmation prompt. |
| `RS-1001` | Entity not found (view, table, schema, namespace, or worker ID). | Verify the entity name with `rockstream view list` or `rockstream cluster workers list`. |
| `RS-1004` | Entity already exists. | Use a unique name or inspect existing definitions. |
| `RS-1005` | Workload not found. | Verify workload name with `rockstream workload list` or create it with `CREATE WORKLOAD`. |
| `RS-1006` | Workload already exists. | Use distinct name or modify existing workload with `rockstream workload alter`. |
| `RS-1007` | View already paused. | Inspect view state with `rockstream view status`. |
| `RS-1008` | View not paused. | Inspect view state with `rockstream view status`. |
| `RS-1012` | SQL syntax or parsing error. | Check SQL query syntax and column references. |
| `RS-1014` | Workload drop rejected because views are currently assigned. | Reassign or drop assigned views before dropping the workload. |
| `RS-1020` | Operator not found in view pipeline. | Run rockstream explain <view> --op-ids to inspect available operator IDs for this view. |
| `RS-1021` | Arrangement key decoding failed or unsupported family. | Check arrangement key syntax or verify if the operator family key codec is supported. |
| `RS-1731` | Control node is not the Raft leader. | Re-resolve control plane leadership and route the request to the active leader. |
| `RS-2006` | Requested subscription epoch is prior to storage retention window. | Subscribe with `--snapshot` or specify a more recent epoch. |
| `RS-2401` | Permission denied due to insufficient RBAC role. | Request elevated RBAC role (PipelineOwner / Admin) or authenticate under an authorized principal. |
| `RS-3613` | Checkpoint export is already in progress. | Wait for the active export to finish; the v0.73 CLI does not expose checkpoint operations (see [Disaster recovery](disaster-recovery.md)). |
| `RS-3614` | Checkpoint export or restore failed validation or storage access. | Inspect checkpoint and object-store state; the v0.73 CLI does not expose checkpoint operations (see [Disaster recovery](disaster-recovery.md)). |
| `RS-4009` | Ingestion source not found. | Check source name with `rockstream source list`. |
| `RS-4017` | Removed cold-tier storage configuration was passed. | Remove legacy cold-tier storage flags. |
| `RS-5030` | In-flight shard migration conflict. | Wait for the active migration to complete before re-initiating shard migration. |
