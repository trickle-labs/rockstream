//! Command-line argument definitions and AST for the single `rockstream` binary.

use clap::{Parser, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::output::OutputFormat;

/// Node role selected by `rockstream start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    All,
    Gateway,
    Worker,
    Control,
    Compactor,
}

/// Durable catalog layout used by offline security administration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum SecurityCatalogLayout {
    All,
    Gateway,
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::All => "all",
                Self::Gateway => "gateway",
                Self::Worker => "worker",
                Self::Control => "control",
                Self::Compactor => "compactor",
            }
        )
    }
}

/// Authentication mode selected by `rockstream start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    Off,
    Scram,
    Md5,
    Oidc,
    Mtls,
}

impl std::fmt::Display for AuthMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Off => "off",
                Self::Scram => "scram",
                Self::Md5 => "md5",
                Self::Oidc => "oidc",
                Self::Mtls => "mtls",
            }
        )
    }
}

/// Target shell for completion generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ShellType {
    Bash,
    Zsh,
    Fish,
}

/// RockStream — a cloud-native incremental view maintenance engine with a
/// PostgreSQL wire access layer.
#[derive(Debug, Clone, Parser)]
#[command(name = "rockstream", version, about, long_about = None)]
pub struct Cli {
    /// Format output as text or JSON.
    #[arg(long, global = true, value_enum, default_value_t = OutputFormat::Text)]
    pub output: OutputFormat,

    /// Format output as JSON (backwards-compatible alias for --output json).
    #[arg(long, global = true)]
    pub json: bool,

    /// Control service URL.
    #[arg(long, global = true)]
    pub control: Option<String>,

    /// Management API endpoint. Defaults to 127.0.0.1:9201 for management commands.
    #[arg(long, global = true)]
    pub management: Option<String>,

    /// Storage directory for local state and artifacts.
    #[arg(long, global = true)]
    pub storage_dir: Option<PathBuf>,

    /// Identity label used by legacy local CLI adapters; not the management API identity.
    #[arg(long, global = true, default_value = "rockstream")]
    pub identity_user: String,

    /// Legacy local role request; not an authenticated grant.
    #[arg(long, global = true, value_parser = ["viewer", "pipeline-owner", "admin"], default_value = "viewer")]
    pub identity_role: String,

    /// Path to the PEM-encoded CA certificate used to validate peer certificates for mTLS.
    #[arg(long = "tls-ca-cert-path", global = true)]
    pub tls_ca_cert_path: Option<PathBuf>,

    /// Path to the PEM-encoded client/server certificate presented during TLS handshake.
    #[arg(long = "tls-cert-path", global = true)]
    pub tls_cert_path: Option<PathBuf>,

    /// Path to the PEM-encoded private key matching `--tls-cert-path`.
    #[arg(long = "tls-key-path", global = true)]
    pub tls_key_path: Option<PathBuf>,

    /// Path to the PEM-encoded certificate chain for internal cluster mTLS.
    #[arg(long = "internal-tls-cert-path", global = true)]
    pub internal_tls_cert_path: Option<PathBuf>,

    /// Path to the PEM-encoded private key for internal cluster mTLS.
    #[arg(long = "internal-tls-key-path", global = true)]
    pub internal_tls_key_path: Option<PathBuf>,

    /// Path to the PEM-encoded CA certificate for internal cluster mTLS.
    #[arg(long = "internal-tls-ca-cert-path", global = true)]
    pub internal_tls_ca_cert_path: Option<PathBuf>,

    /// Allow plaintext internal control traffic for loopback-only development.
    #[arg(long, global = true)]
    pub allow_insecure_internal_dev: bool,

    #[command(subcommand)]
    pub command: Command,
}

impl Cli {
    /// Return the effective output format taking `--json` and `--output` into account.
    pub fn effective_output_format(&self) -> OutputFormat {
        if self.json {
            OutputFormat::Json
        } else {
            self.output
        }
    }
}

#[derive(Debug, Clone, Subcommand)]
#[allow(clippy::large_enum_variant)]
pub enum Command {
    /// Print cluster topology and health status.
    Status,
    /// Show authoritative process health from the management service.
    Health,
    /// List capabilities advertised by the management service.
    Capabilities,
    /// Execute an incremental query against a view or stream via embedded pgwire client.
    Query {
        /// SQL query to execute.
        #[arg(default_value = "")]
        query: String,

        /// Path to SQL file to execute.
        #[arg(long)]
        file: Option<PathBuf>,

        /// Output format: table, json, or csv.
        #[arg(long, default_value = "table")]
        format: String,

        /// Measure and display query execution timing.
        #[arg(long, default_value_t = false)]
        timing: bool,

        /// Gateway address to connect to.
        #[arg(long, default_value = "127.0.0.1:5432")]
        endpoint: String,
    },
    /// Launch interactive SQL/admin REPL shell over live pgwire connection.
    Shell {
        /// Gateway address to connect to.
        #[arg(long, default_value = "127.0.0.1:5432")]
        endpoint: String,
    },
    /// Administrative operations (drain, migrate, raft, checkpoint).
    Admin {
        #[command(subcommand)]
        command: AdminCommand,
    },
    /// Offline security administration against the durable catalog.
    Security {
        #[command(subcommand)]
        command: SecurityCommand,
    },
    /// Developer and offline development tooling.
    Dev {
        #[command(subcommand)]
        command: DevCommand,
    },
    /// Project scaffolding and workspace management.
    Project {
        #[command(subcommand)]
        command: ProjectCommand,
    },
    /// Migrate shard storage formats offline.
    Migrate {
        /// Existing storage format version.
        #[arg(long)]
        from: u8,
        /// Target storage format version.
        #[arg(long)]
        to: u8,
        /// Local path or s3://bucket/prefix containing shard databases.
        #[arg(long)]
        storage: String,
    },
    /// Start a RockStream node.
    Start {
        /// Local storage directory for node state and artifacts.
        #[arg(long)]
        storage: PathBuf,

        /// Node role.
        #[arg(long, value_enum, default_value_t = Role::All)]
        role: Role,

        /// Control service URL (required for the worker, frontier, and compactor roles).
        #[arg(long)]
        control: Option<String>,

        /// Authentication mode. `off` is loopback-only; remote listeners require SCRAM, OIDC, or
        /// mTLS. SCRAM requires an enabled durable login; OIDC requires an issuer,
        /// audience, JWKS URL, and gateway TLS. OIDC accepts RS256 tokens up to 16 KiB and JWKS
        /// responses up to 1 MiB and 100 keys. Key cache TTL is at most 60 seconds (honoring
        /// shorter issuer lifetimes); fetches time out after 5 seconds and retry transient
        /// transport, 429, or server failures once after 250 milliseconds. Expired keys are never
        /// used. mTLS requires its gateway credentials; MD5 is rejected. Omitted uses
        /// `[auth].mode`.
        #[arg(long, value_enum)]
        auth: Option<AuthMode>,

        /// Stable same-host identity advertised during worker registration.
        #[arg(long)]
        host_id: Option<String>,

        /// Explicit worker ID advertised during worker registration.
        #[arg(long)]
        worker_id: Option<u64>,

        /// Availability zone advertised during worker registration.
        #[arg(long)]
        availability_zone: Option<String>,

        /// Metrics HTTP server listen address.
        #[arg(long)]
        metrics_addr: Option<String>,

        /// PostgreSQL wire gateway listen address. With authentication off, non-loopback
        /// addresses are rejected with RS-0002.
        #[arg(long, default_value = "127.0.0.1:5432")]
        listen: String,

        /// Independent HTTP listener for `POST /webhook/<source>` ingestion.
        #[arg(long)]
        webhook_listen: Option<String>,

        /// Comma-separated list of other control nodes in Raft group.
        #[arg(long)]
        raft_peers: Option<String>,

        /// This node's ID within its Raft group.
        #[arg(long)]
        raft_node_id: Option<u64>,

        /// Address this node's Raft peer-RPC listener binds to.
        #[arg(long)]
        raft_bind: Option<String>,

        /// Start an election immediately on boot.
        #[arg(long, default_value_t = false)]
        raft_bootstrap: bool,

        /// Run the control role as a daemon.
        #[arg(long, default_value_t = false)]
        daemon: bool,

        /// Override address worker-facing ControlService binds to.
        #[arg(long)]
        control_bind: Option<String>,

        /// Address the typed management RPC listener binds to.
        #[arg(long)]
        management_addr: Option<String>,

        /// Directory for state shared across control nodes in Raft group.
        #[arg(long)]
        control_shared_storage: Option<PathBuf>,

        /// Root directory of a non-local shard included in query-time scatter read.
        #[arg(long = "query-time-shard-dir")]
        query_time_shard_dirs: Vec<PathBuf>,

        #[arg(long)]
        min_epoch_ms: Option<u64>,
        #[arg(long)]
        checkpoint_retention_count: Option<u32>,
        #[arg(long)]
        state_budget_gb: Option<u64>,
        #[arg(long)]
        exchange_direct_threshold_bytes: Option<usize>,
        #[arg(long)]
        exchange_spill_threshold_mb: Option<u64>,
        #[arg(long)]
        exchange_domain_size: Option<usize>,
        #[arg(long, default_value_t = false)]
        exchange_force_durable: bool,
        #[arg(long)]
        same_host_shm_segment_bytes: Option<usize>,
        #[arg(long)]
        same_host_shm_segments_per_peer: Option<usize>,
        #[arg(long)]
        max_exchange_compression_states: Option<usize>,
        /// Configurable shutdown timeout deadline in seconds (default: 30).
        #[arg(long)]
        shutdown_timeout_secs: Option<u64>,
    },
    /// View inspection commands.
    View {
        #[command(subcommand)]
        command: ViewCommand,
    },
    /// Source inspection commands.
    Source {
        #[command(subcommand)]
        command: SourceCommand,
    },
    /// Schema inspection commands.
    Schema {
        #[command(subcommand)]
        command: SchemaCommand,
    },
    /// Workload inspection commands.
    Workload {
        #[command(subcommand)]
        command: WorkloadCommand,
    },
    /// Cluster administration and inspection commands.
    Cluster {
        #[command(subcommand)]
        command: ClusterCommand,
    },
    /// Shard inspection commands.
    Shard {
        #[command(subcommand)]
        command: ShardCommand,
    },
    /// Checkpoint commands (currently unavailable: no authenticated management endpoint).
    Checkpoint {
        #[command(subcommand)]
        command: CheckpointCommand,
    },
    /// Resource usage inspection commands.
    Resource {
        #[command(subcommand)]
        command: ResourceCommand,
    },
    /// Schema evolution inspection commands.
    #[command(name = "schema-evolution")]
    SchemaEvolution {
        #[command(subcommand)]
        command: SchemaEvolutionCommand,
    },
    /// Local audit-history commands are unavailable; use authenticated `SHOW SECURITY AUDIT`.
    Audit {
        #[command(subcommand)]
        command: AuditCommand,
    },
    /// Generate actor-bound support artifacts through the authenticated management API.
    Support {
        #[command(subcommand)]
        command: SupportCommand,
    },
    /// Explain the incremental execution plan for a view.
    Explain {
        /// View name to explain.
        view: String,
        /// Show calibrated capacity, state memory, and throughput estimates without deploying.
        #[arg(long)]
        estimate: bool,
        /// Show operator IDs and addressability details for intermediate state.
        #[arg(long)]
        op_ids: bool,
    },
    /// Parse, lower, and explain a SQL query without deploying.
    Sql {
        /// SQL query to parse and lower.
        query: String,
    },
    /// Low-level debugging and arrangement state inspection.
    Debug {
        #[command(subcommand)]
        command: DebugCommand,
    },
    /// Print candidate identity and version information.
    Version {
        /// Format version information as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Evidence manifest verification and inspection.
    Manifest {
        #[command(subcommand)]
        command: ManifestCommand,
    },
    /// Run release qualification suite or check prerequisites.
    Qualify {
        /// Check execution environment prerequisites fail-closed.
        #[arg(long)]
        check_prerequisites: bool,
        /// Qualification test suite to execute.
        #[arg(long)]
        suite: Option<String>,
        /// Output file path for raw metrics and summary.
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Configuration validation and effective printing.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Generate shell completion scripts for Bash, Zsh, or Fish.
    Completions {
        /// Target shell to generate completions for.
        #[arg(value_enum)]
        shell: ShellType,
    },
    /// Initialize a new RockStream project from a template.
    Init {
        /// Project name (defaults to "my_project").
        #[arg(default_value = "my_project")]
        name: String,

        /// Project template: "local", "kafka", or "postgres-cdc".
        #[arg(long, default_value = "local")]
        template: String,

        /// Target directory to scaffold the project into (defaults to ./<name>).
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Overwrite existing files in non-empty directory.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Run an embedded demonstration scenario proving incremental view maintenance.
    Demo {
        /// Demo scenario to execute (default: orders).
        #[arg(long, default_value = "orders")]
        scenario: String,
        /// Storage directory for local state and artifacts.
        #[arg(long)]
        storage: Option<PathBuf>,
        /// PostgreSQL wire gateway listen address. With authentication off, non-loopback
        /// addresses are rejected with RS-0002.
        #[arg(long, default_value = "127.0.0.1:0")]
        listen: String,
        /// Retain demo storage directory after execution.
        #[arg(long)]
        keep: bool,
        /// Optional presentation delay in milliseconds between scenario steps (max 5000).
        #[arg(long, default_value_t = 0)]
        step_delay_ms: u64,
    },
    /// Run non-destructive diagnostic checks on binary, config, system, storage, and network reachability.
    Doctor {
        /// Path to configuration file to validate.
        #[arg(long)]
        config: Option<PathBuf>,
        /// Storage path or s3:// URL to validate.
        #[arg(long)]
        storage: Option<String>,
        /// Control service URL to probe.
        #[arg(long)]
        control: Option<String>,
        /// PostgreSQL wire gateway address (host:port) to probe.
        #[arg(long)]
        gateway: Option<String>,
        /// Perform active storage write/read/delete probe.
        #[arg(long)]
        deep: bool,
        /// Include Docker daemon socket accessibility check.
        #[arg(long)]
        include_docker: bool,
        /// Check execution timeout in seconds (default 5, max 30).
        #[arg(long, default_value_t = 5)]
        timeout: u64,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ConfigCommand {
    /// Show the server's effective configuration with secret values redacted.
    Summary,
    /// Validate RockStream configuration files for syntax, unknown keys, and semantic bounds.
    Validate {
        /// Path to configuration file to validate (defaults to standard search paths).
        #[arg(long)]
        file: Option<PathBuf>,
        /// Enforce strict validation (fail on unknown or deprecated keys).
        #[arg(long, default_value_t = true)]
        strict: bool,
        /// Validate accessibility of referenced TLS certificate and key files.
        #[arg(long)]
        check_files: bool,
    },
    /// Print the effective configuration resolved from defaults, config file, environment, and CLI flags.
    #[command(name = "print-effective")]
    PrintEffective {
        /// Path to configuration file (defaults to standard search paths).
        #[arg(long)]
        file: Option<PathBuf>,
        /// Include source origin annotations in the printed configuration.
        #[arg(long, visible_alias = "origins")]
        show_origins: bool,
        #[arg(long)]
        min_epoch_ms: Option<u64>,
        #[arg(long)]
        checkpoint_retention_count: Option<u32>,
        #[arg(long)]
        state_budget_gb: Option<u64>,
        #[arg(long)]
        exchange_direct_threshold_bytes: Option<usize>,
        #[arg(long)]
        exchange_spill_threshold_mb: Option<u64>,
        #[arg(long)]
        exchange_domain_size: Option<usize>,
        #[arg(long, default_value_t = false)]
        exchange_force_durable: bool,
        #[arg(long)]
        same_host_shm_segment_bytes: Option<usize>,
        #[arg(long)]
        same_host_shm_segments_per_peer: Option<usize>,
        #[arg(long)]
        max_exchange_compression_states: Option<usize>,
        #[arg(long)]
        webhook_listen: Option<String>,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ManifestCommand {
    /// Validate an evidence-manifest.json file.
    Validate {
        /// Path to the evidence-manifest.json file.
        path: PathBuf,
        /// Optional base directory containing referenced artifact files.
        #[arg(long)]
        base_dir: Option<PathBuf>,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DebugCommand {
    /// Inspect intermediate arrangement Z-set state for an operator.
    Arrangement {
        /// View name to inspect.
        view: String,
        /// Operator ID to inspect.
        op_id: String,
        /// Key expression to inspect.
        key: String,
        /// Historical epoch to inspect.
        #[arg(long)]
        epoch: Option<u64>,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ViewCommand {
    /// List all views.
    List,
    /// Show detailed view metadata.
    Show {
        /// View name.
        name: String,
    },
    /// Show view lifecycle and freshness status.
    Status {
        /// Optional view name filter.
        name: Option<String>,
    },
    /// Pause an active view.
    Pause {
        /// View name.
        name: String,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
    /// Resume a paused view.
    Resume {
        /// View name.
        name: String,
    },
    /// Query view results.
    Query {
        /// View name.
        name: String,
        /// Maximum rows to return.
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Stream live view updates.
    Subscribe {
        /// View name.
        name: String,
        /// Start streaming from a specific epoch.
        #[arg(long)]
        from_epoch: Option<u64>,
        /// Begin subscription with a baseline snapshot.
        #[arg(long)]
        snapshot: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum SourceCommand {
    /// List all sources.
    List,
    /// Show source connector detail.
    Show {
        /// Source name.
        name: String,
    },
    /// Pause source ingestion.
    Pause {
        /// Source name.
        name: String,
    },
    /// Resume paused source ingestion.
    Resume {
        /// Source name.
        name: String,
    },
    /// Drop a source connector.
    Drop {
        /// Source name.
        name: String,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum SchemaCommand {
    /// List all tables and views in the schema.
    List,
    /// Show schema columns for a table or view.
    Show {
        /// Table or view name.
        name: String,
    },
    /// Create a new schema table.
    Create {
        /// Table name.
        name: String,
        /// Column specification.
        #[arg(long)]
        columns: Option<String>,
    },
    /// Drop a schema table or view.
    Drop {
        /// Table name.
        name: String,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum WorkloadCommand {
    /// List all workloads.
    List,
    /// Show workload definition detail.
    Show {
        /// Workload name.
        name: String,
    },
    /// Create a new workload.
    Create {
        /// Workload name.
        name: String,
        /// Scheduling priority.
        #[arg(long)]
        priority: Option<u32>,
        /// Freshness SLO in milliseconds.
        #[arg(long)]
        freshness_slo_ms: Option<u64>,
        /// Memory limit in bytes.
        #[arg(long)]
        memory_limit: Option<u64>,
        /// Maximum worker parallelism.
        #[arg(long)]
        max_parallelism: Option<usize>,
    },
    /// Alter an existing workload.
    Alter {
        /// Workload name.
        name: String,
        /// Scheduling priority.
        #[arg(long)]
        priority: Option<u32>,
        /// Freshness SLO in milliseconds.
        #[arg(long)]
        freshness_slo_ms: Option<u64>,
        /// Memory limit in bytes.
        #[arg(long)]
        memory_limit: Option<u64>,
        /// Maximum worker parallelism.
        #[arg(long)]
        max_parallelism: Option<usize>,
    },
    /// Drop a workload.
    Drop {
        /// Workload name.
        name: String,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ShardCommand {
    /// List all shards and their lease assignments.
    List,
    /// Show one shard and its current lease.
    Show {
        /// Shard ID.
        shard_id: u64,
    },
    /// Migrate a shard to another worker.
    Migrate {
        /// Shard ID.
        shard_id: u64,
        /// Target worker ID.
        #[arg(long)]
        to: u64,
        /// UUID reused to retry or reconcile this migration.
        #[arg(long)]
        idempotency_key: Option<uuid::Uuid>,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum CheckpointCommand {
    /// List cluster checkpoints.
    List,
    /// Show per-shard checkpoint alignment state.
    Show {
        /// Checkpoint ID.
        checkpoint_id: u64,
    },
    /// Export latest committed checkpoint.
    Export {
        /// Destination object-store URL.
        #[arg(long)]
        destination: String,
    },
    /// Restore committed export.
    Restore {
        /// Export object-store URL.
        #[arg(long)]
        source: String,
        /// Fresh target object-store URL.
        #[arg(long)]
        storage: String,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum SupportCommand {
    /// Generate or download an actor-bound management support artifact.
    Artifact {
        #[command(subcommand)]
        command: SupportArtifactCommand,
    },
    /// Unavailable without authenticated support authorization; use `support artifact create`.
    Bundle {
        /// Optional view name filter.
        #[arg(long)]
        view: Option<String>,
        /// Optional duration filter.
        #[arg(long)]
        since: Option<String>,
        /// Output file path for the support bundle.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Unavailable without authenticated diagnostic authorization; use `support artifact create`.
    Diagnose {
        /// Look up the most recent occurrence for this catalog code.
        #[arg(long, conflicts_with = "correlation_id")]
        code: Option<String>,
        /// Look up an occurrence by its correlation UUID.
        #[arg(long, conflicts_with = "code")]
        correlation_id: Option<String>,
        /// Output file path for the support bundle.
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum SupportArtifactCommand {
    /// Generate a sanitized artifact through the authenticated management API.
    Create {
        /// Optional node scope; omit to capture cluster metadata.
        #[arg(long)]
        node_id: Option<u64>,
        /// Client-generated identity used to retry or reconcile this request.
        #[arg(long)]
        idempotency_key: Option<uuid::Uuid>,
    },
    /// Download an artifact returned by `support artifact create`.
    Download {
        /// Opaque artifact UUID returned by the management API.
        opaque_id: uuid::Uuid,
        /// Local destination for the downloaded bytes.
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ResourceCommand {
    /// Show per-view and per-workload resource usage.
    Usage {
        /// Optional workload name filter.
        #[arg(long)]
        workload: Option<String>,
    },
    /// Show aggregate cluster resource usage.
    Cluster,
}

#[derive(Debug, Clone, Subcommand)]
pub enum SchemaEvolutionCommand {
    /// Show schema evolution status.
    Status,
    /// Show schema evolution version history.
    History,
}

#[derive(Debug, Clone, Subcommand)]
pub enum AuditCommand {
    /// Unavailable for local logs; use authenticated `SHOW SECURITY AUDIT`.
    Tail {
        /// Maximum events to return (max 1000).
        #[arg(long, default_value_t = 100)]
        max: usize,
    },
    /// Unavailable for local logs; use authenticated `SHOW SECURITY AUDIT`.
    Query {
        /// Substring filter for actor, action, or resource.
        #[arg(long)]
        filter: Option<String>,
        /// Maximum events to return (max 1000).
        #[arg(long, default_value_t = 100)]
        max: usize,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ClusterCommand {
    /// Show cluster status and leadership.
    Status,
    /// Show cluster quotas and capacity limits.
    Quotas,
    /// Worker administration commands.
    Workers {
        #[command(subcommand)]
        command: WorkerCommand,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum WorkerCommand {
    /// List all registered workers.
    List,
    /// Show detailed worker status.
    Status {
        /// Optional worker ID.
        worker_id: Option<u64>,
    },
    /// Begin draining a worker.
    Drain {
        /// Control-plane worker-facing TCP address.
        #[arg(long)]
        control: Option<String>,
        /// Worker ID to drain.
        worker_id: u64,
        /// UUID reused to retry or reconcile this drain.
        #[arg(long)]
        idempotency_key: Option<uuid::Uuid>,
        /// Confirm destructive action without interactive prompt.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum AdminCommand {
    /// Gracefully drain workloads from a worker node.
    Drain {
        /// Worker ID to drain.
        #[arg(long)]
        worker_id: u64,
        /// UUID reused to retry or reconcile this drain.
        #[arg(long)]
        idempotency_key: Option<uuid::Uuid>,
        /// Control service URL.
        #[arg(long)]
        control: Option<String>,
        /// Automatically confirm execution without interactive prompt.
        #[arg(long, short = 'y')]
        yes: bool,
    },
    /// Migrate a shard to a target worker node.
    Migrate {
        /// Shard ID to migrate.
        #[arg(long)]
        shard_id: u64,
        /// Target worker ID.
        #[arg(long)]
        target_worker: u64,
        /// UUID reused to retry or reconcile this migration.
        #[arg(long)]
        idempotency_key: Option<uuid::Uuid>,
        /// Control service URL.
        #[arg(long)]
        control: Option<String>,
    },
    /// Inspect or cancel durable management operations.
    Operation {
        #[command(subcommand)]
        command: OperationCommand,
    },
    /// Raft consensus administrative inspection and operations.
    Raft {
        #[command(subcommand)]
        command: RaftAdminCommand,
    },
    /// Checkpoint administration (currently unavailable: no authenticated management endpoint).
    Checkpoint {
        #[command(subcommand)]
        command: CheckpointCommand,
    },
    /// Create backups through authenticated management; inspect or verify local backup files.
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    /// Unavailable until the CLI exposes an authenticated backup-restore endpoint.
    Restore {
        /// Source backup directory or object-store URI.
        source: String,
        /// Target destination directory.
        #[arg(long, short = 't')]
        target: Option<String>,
        /// Force overwrite of existing non-empty destination.
        #[arg(long, short = 'y')]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum SecurityCommand {
    /// Preprovision the first administrator before opening application listeners.
    #[command(name = "preprovision-admin")]
    PreprovisionAdministrator {
        /// Select `all` for `--role all`, or `gateway` for `--role gateway`/`control`.
        #[arg(long, value_enum)]
        layout: SecurityCatalogLayout,
        /// Node storage directory used by `start --storage` for this deployment.
        #[arg(long)]
        storage: PathBuf,
        /// JSON-serialized SecurityPrincipal containing an enabled interactive cluster administrator.
        #[arg(long)]
        principal_file: PathBuf,
        /// Stable catalog operation ID to reuse if this command must be retried.
        #[arg(long)]
        operation_id: u64,
        /// Confirm the deployment is stopped and the selected durable store is correct.
        #[arg(long)]
        yes: bool,
    },
    /// Replace login methods for an existing administrator while the deployment is stopped.
    #[command(name = "recover-admin")]
    RecoverAdministratorCredentials {
        /// Select `all` for `--role all`, or `gateway` for `--role gateway`/`control`.
        #[arg(long, value_enum)]
        layout: SecurityCatalogLayout,
        /// Node storage directory used by `start --storage` for this deployment.
        #[arg(long)]
        storage: PathBuf,
        /// ID of the existing active cluster administrator to recover.
        #[arg(long)]
        principal_id: u64,
        /// JSON array of replacement `LoginMethod` entries; contains no plaintext password.
        #[arg(long)]
        login_methods_file: PathBuf,
        /// Stable catalog operation ID to reuse if this command must be retried.
        #[arg(long)]
        operation_id: u64,
        /// Confirm the deployment is stopped and the selected durable store is correct.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum OperationCommand {
    /// List retained management operations.
    List,
    /// Show one management operation.
    Show { operation_id: String },
    /// Cancel an operation before its irreversible boundary.
    Cancel { operation_id: String },
}

#[derive(Debug, Clone, Subcommand)]
pub enum BackupCommand {
    /// Create a full point-in-time backup through authenticated management.
    Create {
        /// Destination directory or URI.
        destination: String,
        /// UUID reused to retry or reconcile this management backup operation.
        #[arg(long, requires = "management")]
        idempotency_key: Option<uuid::Uuid>,
    },
    /// Inspect a backup manifest and point-in-time consistency metadata.
    Inspect {
        /// Destination directory or URI.
        destination: String,
    },
    /// Cryptographically verify backup integrity against manifest checksums.
    Verify {
        /// Destination directory or URI.
        destination: String,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum RaftAdminCommand {
    /// Inspect Raft consensus cluster membership and leadership.
    Status,
}

#[derive(Debug, Clone, Subcommand)]
pub enum DevCommand {
    /// Evidence manifest verification and inspection.
    Manifest {
        #[command(subcommand)]
        command: ManifestCommand,
    },
    /// Run release qualification suite or check prerequisites.
    Qualify {
        /// Check execution environment prerequisites fail-closed.
        #[arg(long)]
        check_prerequisites: bool,
        /// Qualification test suite to execute.
        #[arg(long)]
        suite: Option<String>,
        /// Output file path for raw metrics and summary.
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Low-level debugging and arrangement state inspection.
    Debug {
        #[command(subcommand)]
        command: DebugCommand,
    },
    /// Parse, lower, and explain a SQL query without deploying.
    Sql {
        /// SQL query to parse and lower.
        query: String,
    },
    /// Run offline dataflow simulation.
    Sim {
        /// Path to simulation scenario definition.
        #[arg(long)]
        scenario: Option<PathBuf>,
    },
    /// Generate shell completion scripts for Bash, Zsh, or Fish.
    Completions {
        /// Target shell to generate completions for.
        #[arg(value_enum)]
        shell: ShellType,
    },
    /// Explain the incremental execution plan for a view.
    Explain {
        /// View name to explain.
        view: String,
        /// Show calibrated capacity, state memory, and throughput estimates without deploying.
        #[arg(long)]
        estimate: bool,
        /// Show operator IDs and addressability details for intermediate state.
        #[arg(long)]
        op_ids: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ProjectCommand {
    /// Initialize a new RockStream project from a template.
    Init {
        /// Project name (defaults to "my_project").
        #[arg(default_value = "my_project")]
        name: String,

        /// Project template: "local" (experimental templates are in examples/experimental/).
        #[arg(long, default_value = "local")]
        template: String,

        /// Target directory to scaffold the project into (defaults to ./<name>).
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Overwrite existing files in non-empty directory.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Scaffold a new RockStream project into a new directory.
    New {
        /// Project name.
        name: String,

        /// Project template: "local".
        #[arg(long, default_value = "local")]
        template: String,

        /// Target directory to scaffold the project into (defaults to ./<name>).
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Overwrite existing files in non-empty directory.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Apply project schema and seed data over live pgwire connection.
    Apply {
        /// Project directory containing project.toml (defaults to current dir).
        #[arg(long, default_value = ".")]
        dir: PathBuf,

        /// Gateway address to connect to (defaults to 127.0.0.1:5432).
        #[arg(long, default_value = "127.0.0.1:5432")]
        endpoint: String,

        /// Connection / statement timeout in seconds.
        #[arg(long, default_value_t = 30)]
        timeout: u64,
    },
    /// Verify project materialized views against expected query results.
    Verify {
        /// Project directory containing project.toml (defaults to current dir).
        #[arg(long, default_value = ".")]
        dir: PathBuf,

        /// Gateway address to connect to (defaults to 127.0.0.1:5432).
        #[arg(long, default_value = "127.0.0.1:5432")]
        endpoint: String,

        /// Connection / statement timeout in seconds.
        #[arg(long, default_value_t = 30)]
        timeout: u64,
    },
}
