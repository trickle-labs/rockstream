#![allow(clippy::result_large_err)]

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{SecondsFormat, Utc};
use futures::Stream;
use prost::Message;
use rockstream_management_proto::{ensure_protocol_version, v1};
use rockstream_storage::catalog::{CatalogMutation, CatalogStore, CatalogTxn};
use rockstream_types::authorization::{
    AuditCorrelation, AuditField, AuditIdentity, PermissionPreset, PolicyScope, ScopedActionGrant,
    ScopedPresetGrant, SecurityAction, SecurityAuditClass, SecurityAuditOutcome,
    SecurityAuditRecord, SecurityPrincipal, SECURITY_AUDIT_FORMAT_VERSION,
};
use rockstream_types::config::NodeConfig;
use rockstream_types::diagnostic::redact_secrets;
use rockstream_types::ids::{PrincipalId, ShardId, WorkerId};
use rockstream_types::topology::WorkerInfo;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::server::TlsStream;
use tonic::transport::server::Connected;
use tonic::{Request, Response, Status};

use crate::management_store::{
    ManagementOperationStore, OperationRecord, OperationStatus, OperationStoreError,
    MAX_OPERATION_PAGE_SIZE,
};
use crate::service::{
    ManagementAckWaiters, ManagementBackupRuntime, ManagementDrainRuntime,
    ManagementMigrationRuntime, MAX_MANAGEMENT_ACK_WAITERS,
};
use crate::shard::ShardManager;
use crate::support_artifact::{
    ArtifactExpiry, ArtifactStoreError, SupportArtifactStore, ARTIFACT_CLEANUP_INTERVAL,
    ARTIFACT_TTL, MAX_ARTIFACT_BYTES,
};
use crate::topology::TopologyCatalog;

const DEFAULT_PAGE_SIZE: usize = 50;
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_MANAGEMENT_REQUESTS: usize = 64;

struct BoundedJsonBuffer {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl io::Write for BoundedJsonBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let remaining = self.limit.saturating_sub(self.bytes.len());
        if bytes.len() > remaining {
            self.bytes.extend_from_slice(&bytes[..remaining]);
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "security audit record exceeds response limit",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn security_deployment_fingerprint(config: &NodeConfig, catalog_namespace: &str) -> String {
    let context = format!(
        "{:?}|{:?}|{catalog_namespace}",
        config.storage.url, config.control.shared_storage,
    );
    hex::encode(Sha256::digest(context.as_bytes()))
}

fn has_management_admin(principals: &[SecurityPrincipal]) -> bool {
    principals.iter().any(|principal| {
        principal.enabled
            && principal.preset_grants.iter().any(|grant| {
                grant.preset == PermissionPreset::Administrator
                    && grant.scope == PolicyScope::Cluster
            })
            && principal.login_methods.iter().any(|method| {
                matches!(
                    method,
                    rockstream_types::authorization::LoginMethod::Mtls { .. }
                )
            })
    })
}

#[derive(Serialize)]
struct DrainWorkerDigest {
    worker_id: u64,
}

#[derive(Serialize)]
struct MigrateShardDigest {
    shard_id: u64,
    target_node_id: u64,
}

#[derive(Serialize)]
struct CreateBackupDigest {
    destination: String,
}

#[derive(Serialize)]
struct SupportArtifactDigest {
    principal_id: u64,
    node_id: Option<u64>,
}

#[derive(Serialize)]
struct SecurityPrincipalCreateDigest {
    deployment_id: String,
    principal: SecurityPrincipal,
    grantor_id: u64,
    grantor_revision: u64,
    certificate_sha256: String,
}

#[derive(Serialize)]
struct SecurityPrincipalDeleteDigest {
    deployment_id: String,
    principal_id: u64,
    expected_revision: u64,
    grantor_id: u64,
    grantor_revision: u64,
    certificate_sha256: String,
}

#[derive(Serialize)]
struct SupportArtifactDocument {
    format_version: u16,
    generated_at_ms: u64,
    scope: String,
    source_version: String,
    topology_revision: u64,
    active_operations: usize,
    retained_operations: usize,
    node: Option<SupportArtifactNode>,
}

#[derive(Serialize)]
struct SupportArtifactNode {
    node_id: String,
    role: String,
    healthy: bool,
    state: String,
}

struct SupportArtifactAudit<'a> {
    operation_id: AuditField<String>,
    correlation: AuditCorrelation,
    artifact_id: &'a str,
    scope: &'a PolicyScope,
    action: SecurityAuditClass,
    outcome: SecurityAuditOutcome,
    before_state: AuditField<String>,
    after_state: AuditField<String>,
}

impl<'a> SupportArtifactAudit<'a> {
    fn into_record(
        self,
        principal_id: PrincipalId,
        policy_revision: u64,
    ) -> Result<SecurityAuditRecord, Status> {
        Ok(SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: format!("support-artifact-{}", uuid::Uuid::new_v4()),
            timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
            actor: AuditIdentity::Verified(format!("principal:{}", principal_id.0)),
            target: AuditField::Known(format!("support-artifact:{}", self.artifact_id)),
            scope: AuditField::Known(
                serde_json::to_string(self.scope)
                    .map_err(|_| Status::internal("support artifact scope serialization failed"))?,
            ),
            action: self.action,
            outcome: self.outcome,
            correlation: self.correlation,
            operation_id: self.operation_id,
            policy_revision: AuditField::Known(policy_revision),
            before_state: self.before_state,
            after_state: self.after_state,
        })
    }

    fn operation(
        artifact_id: &'a str,
        scope: &'a PolicyScope,
        action: SecurityAuditClass,
        outcome: SecurityAuditOutcome,
        before_state: AuditField<String>,
        after_state: AuditField<String>,
    ) -> Self {
        Self {
            operation_id: AuditField::Known(artifact_id.to_owned()),
            correlation: AuditCorrelation::Observed(artifact_id.to_owned()),
            artifact_id,
            scope,
            action,
            outcome,
            before_state,
            after_state,
        }
    }

    fn download_denial(artifact_id: &'a str, scope: &'a PolicyScope) -> Self {
        Self {
            operation_id: AuditField::NotApplicable,
            correlation: AuditCorrelation::Unknown,
            artifact_id,
            scope,
            action: SecurityAuditClass::AuthorizationDenial,
            outcome: SecurityAuditOutcome::Denied,
            before_state: AuditField::NotApplicable,
            after_state: AuditField::NotApplicable,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SecurityPrincipalGrantChange {
    deployment_id: String,
    principal_id: u64,
    expected_revision: u64,
    grantor_id: u64,
    grantor_revision: u64,
    certificate_sha256: String,
    preset_grants: Vec<ScopedPresetGrant>,
    scoped_grants: Vec<ScopedActionGrant>,
}

#[derive(Debug, Serialize)]
struct SecurityPrincipalGrantResult {
    principal_id: u64,
    revision: u64,
    preset_grants: Vec<ScopedPresetGrant>,
    scoped_grants: Vec<ScopedActionGrant>,
    effective_permissions: Vec<ScopedActionGrant>,
}

#[derive(Clone)]
pub struct ManagementService {
    catalog: TopologyCatalog,
    shard_manager: ShardManager,
    operations: ManagementOperationStore,
    config: Arc<NodeConfig>,
    drain_runtime: Option<ManagementDrainRuntime>,
    migration_runtime: Option<ManagementMigrationRuntime>,
    backup_runtime: Option<ManagementBackupRuntime>,
    migration_waiters: Option<ManagementAckWaiters>,
    backup_waiters: Option<ManagementAckWaiters>,
    security_catalog: Option<Arc<dyn CatalogStore>>,
    request_gate: Arc<Semaphore>,
    support_artifacts: SupportArtifactStore,
    support_generation_gate: Arc<Semaphore>,
    support_download_gate: Arc<Semaphore>,
}

#[derive(Clone)]
struct ManagementConnectionInfo {
    certificate_sha256: [u8; 32],
    principal_id: PrincipalId,
    closed: Arc<AtomicBool>,
}

impl ManagementConnectionInfo {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

struct ManagementTlsStream {
    stream: TlsStream<TcpStream>,
    info: ManagementConnectionInfo,
}

impl Connected for ManagementTlsStream {
    type ConnectInfo = ManagementConnectionInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.info.clone()
    }
}

impl AsyncRead for ManagementTlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.info.is_closed() {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for ManagementTlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.info.is_closed() {
            return Poll::Ready(Err(management_session_closed()));
        }
        Pin::new(&mut this.stream).poll_write(context, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.info.is_closed() {
            return Poll::Ready(Err(management_session_closed()));
        }
        Pin::new(&mut this.stream).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.info.is_closed() {
            return Poll::Ready(Err(management_session_closed()));
        }
        Pin::new(&mut this.stream).poll_shutdown(context)
    }
}

fn management_session_closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "management session closed")
}

fn required_audit_unavailable<T>(request: &Request<T>, message: &'static str) -> Status {
    if let Some(peer) = request.extensions().get::<ManagementConnectionInfo>() {
        peer.close();
    }
    Status::unavailable(message)
}

impl ManagementService {
    pub fn new(
        catalog: TopologyCatalog,
        shard_manager: ShardManager,
        operations: ManagementOperationStore,
        config: NodeConfig,
    ) -> Self {
        let support_artifacts = SupportArtifactStore::new(operations.object_store());
        Self {
            catalog,
            shard_manager,
            operations,
            config: Arc::new(config),
            drain_runtime: None,
            migration_runtime: None,
            backup_runtime: None,
            migration_waiters: None,
            backup_waiters: None,
            security_catalog: None,
            request_gate: Arc::new(Semaphore::new(MAX_MANAGEMENT_REQUESTS)),
            support_artifacts,
            support_generation_gate: Arc::new(Semaphore::new(1)),
            support_download_gate: Arc::new(Semaphore::new(8)),
        }
    }

    pub fn with_security_catalog(mut self, catalog: Arc<dyn CatalogStore>) -> Self {
        self.security_catalog = Some(catalog);
        self
    }

    async fn flush_operation_audit(
        &self,
        record: OperationRecord,
    ) -> Result<OperationRecord, String> {
        let Some(audit) = record.pending_audit().cloned() else {
            return Ok(record);
        };
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| "management security catalog is unavailable".to_owned())?;
        append_security_audit(catalog.as_ref(), audit.clone()).await?;
        self.operations
            .clear_pending_audit(record.operation_id(), &audit.event_id)
            .await
            .map_err(|error| error.to_string())?;
        self.operations
            .get(record.operation_id())
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "audited operation disappeared".to_owned())
    }

    async fn flush_pending_operation_audits(&self) -> Result<(), String> {
        for record in self
            .operations
            .pending_audit_records()
            .await
            .map_err(|error| error.to_string())?
        {
            self.flush_operation_audit(record).await?;
        }
        Ok(())
    }

    pub(crate) fn with_drain_runtime(mut self, runtime: ManagementDrainRuntime) -> Self {
        self.drain_runtime = Some(runtime);
        self
    }

    pub(crate) fn with_migration_runtime(mut self, runtime: ManagementMigrationRuntime) -> Self {
        self.migration_waiters = Some(runtime.waiters.clone());
        self.migration_runtime = Some(runtime);
        self
    }

    pub(crate) fn with_backup_runtime(mut self, runtime: ManagementBackupRuntime) -> Self {
        self.backup_waiters = Some(runtime.waiters.clone());
        self.backup_runtime = Some(runtime);
        self
    }

    pub async fn start(
        &self,
        bind_addr: &str,
        reloader: Arc<crate::tls::TlsCertificateReloader>,
    ) -> std::io::Result<ManagementServiceHandle> {
        let mut recover = self
            .operations
            .nonterminal()
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let deployment_id = self.deployment_fingerprint();
        recover.retain(|record| {
            record.kind() != crate::management_store::OperationKind::SecurityPrincipalGrants
                || record
                    .request()
                    .and_then(|request| request.get("deployment_id"))
                    .and_then(serde_json::Value::as_str)
                    == Some(deployment_id.as_str())
        });
        let mut recovery_conflicts = std::collections::HashSet::new();
        for record in &mut recover {
            if record.status() == crate::management_store::OperationStatus::Running {
                match self
                    .operations
                    .transition_if(
                        record.operation_id(),
                        record.status(),
                        record.phase(),
                        crate::management_store::OperationUpdate {
                            status: crate::management_store::OperationStatus::Waiting,
                            updated_at_ms: Utc::now().timestamp_millis(),
                            progress: record.progress(),
                            phase: record.phase().map(str::to_owned),
                            error_code: None,
                            next_steps: vec![
                                "Management restarted; reconcile this operation before retrying."
                                    .to_owned(),
                            ],
                        },
                    )
                    .await
                {
                    Ok(recovered) => *record = recovered,
                    Err(crate::management_store::OperationStoreError::TransitionConflict(_)) => {
                        recovery_conflicts.insert(record.operation_id().to_owned());
                    }
                    Err(error) => {
                        return Err(std::io::Error::other(error.to_string()));
                    }
                }
            }
        }
        recover.retain(|record| {
            !recovery_conflicts.contains(record.operation_id())
                && matches!(
                    record.status(),
                    crate::management_store::OperationStatus::Pending
                        | crate::management_store::OperationStatus::Waiting
                )
        });
        let security_catalog = self.security_catalog.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "RS-2405: management API requires the durable security catalog",
            )
        })?;
        security_catalog
            .refresh()
            .await
            .map_err(|error| io::Error::other(format!("management security catalog: {error}")))?;
        let principals = security_catalog
            .list_security_principals()
            .await
            .map_err(|error| io::Error::other(format!("management security catalog: {error}")))?;
        if !has_management_admin(&principals) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RS-2405: management API requires a preprovisioned mTLS administrator",
            ));
        }
        self.flush_pending_operation_audits()
            .await
            .map_err(|error| {
                io::Error::other(format!("management operation audit recovery: {error}"))
            })?;

        match self.support_artifacts.initialize().await {
            Ok(()) => {
                self.support_artifacts
                    .cleanup_expired_for_startup(|| Utc::now().timestamp_millis().max(1) as u64)
                    .await
                    .map_err(|error| {
                        io::Error::other(format!("management support artifact recovery: {error:?}"))
                    })?;
            }
            Err(ArtifactStoreError::Unsupported) => {
                self.support_artifacts.disable();
                tracing::warn!("management support artifacts disabled: object store lacks atomic conditional writes");
            }
            Err(error) => {
                return Err(io::Error::other(format!(
                    "management support artifact storage: {error:?}"
                )));
            }
        }
        for record in recover.iter().filter(|record| {
            record.kind() == crate::management_store::OperationKind::SecurityPrincipalGrants
        }) {
            let recovered = self
                .process_security_principal_grants(record)
                .await
                .map_err(|error| io::Error::other(format!("security grant recovery: {error}")))?;
            if !recovered.status().is_terminal() {
                return Err(io::Error::other(
                    "security grant recovery is waiting for durable audit; management listener remains closed",
                ));
            }
        }

        let listener = TcpListener::bind(bind_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, _) = broadcast::channel(1);
        let (incoming_tx, incoming_rx) =
            mpsc::channel::<Result<ManagementTlsStream, io::Error>>(MAX_MANAGEMENT_REQUESTS);
        let mut accept_shutdown = shutdown_tx.subscribe();
        let accept_service = self.clone();
        let handshake_gate = Arc::new(Semaphore::new(MAX_MANAGEMENT_REQUESTS));
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    accepted = listener.accept() => accepted,
                    _ = accept_shutdown.recv() => break,
                };
                let (stream, peer_addr) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        tracing::warn!(%error, "management listener accept failed");
                        continue;
                    }
                };
                let permit = match handshake_gate.clone().acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => break,
                };
                let service = accept_service.clone();
                let reloader = reloader.clone();
                let incoming_tx = incoming_tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let handshake = tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        reloader.current_acceptor().accept(stream),
                    )
                    .await;
                    match handshake {
                        Ok(Ok(stream)) => match service.authenticate_tls_peer(&stream).await {
                            Ok(info) => {
                                let _ = incoming_tx
                                    .send(Ok(ManagementTlsStream { stream, info }))
                                    .await;
                            }
                            Err(error) => {
                                tracing::warn!(%error, %peer_addr, "management client identity rejected")
                            }
                        },
                        Ok(Err(_)) | Err(_) => {
                            if let Err(error) = service.record_authentication_failure().await {
                                tracing::error!(
                                    code = %rockstream_types::error_code::RS_0003,
                                    %error,
                                    %peer_addr,
                                    "management authentication audit failed"
                                );
                            }
                            tracing::warn!(%peer_addr, "management mTLS handshake rejected");
                        }
                    }
                });
            }
        });
        let incoming = futures::stream::unfold(incoming_rx, |mut receiver| async move {
            receiver.recv().await.map(|stream| (stream, receiver))
        });
        let mut shutdown_rx = shutdown_tx.subscribe();
        let service = self.clone();
        tokio::spawn(async move {
            let api = v1::management_service_server::ManagementServiceServer::new(service)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            let result = tonic::transport::Server::builder()
                .max_concurrent_streams(Some(64))
                .add_service(api)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.recv().await;
                })
                .await;
            if let Err(error) = result {
                tracing::error!(code = %rockstream_types::error_code::RS_0001, %error, "management service stopped");
            }
        });
        let reconciler = self.clone();
        let mut reconcile_shutdown = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = interval.tick() => match reconciler.operations.nonterminal().await {
                        Ok(records) => {
                            for record in records {
                                reconciler.reconcile(&record).await;
                            }
                        }
                        Err(error) => tracing::warn!(%error, "management reconciliation scan failed"),
                    },
                    _ = reconcile_shutdown.recv() => break,
                }
            }
        });
        if self.support_artifacts.is_available() {
            let artifacts = self.support_artifacts.clone();
            let mut artifact_shutdown = shutdown_tx.subscribe();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(ARTIFACT_CLEANUP_INTERVAL);
                loop {
                    tokio::select! {
                        _ = interval.tick() => if let Err(error) = artifacts.cleanup_expired(Utc::now().timestamp_millis().max(1) as u64).await {
                            tracing::warn!(?error, "management support artifact cleanup failed");
                        },
                        _ = artifact_shutdown.recv() => break,
                    }
                }
            });
        }
        for record in recover.into_iter().filter(|record| {
            record.kind() != crate::management_store::OperationKind::SecurityPrincipalGrants
        }) {
            self.reconcile(&record).await;
        }
        Ok(ManagementServiceHandle { addr, shutdown_tx })
    }

    fn ensure_version(version: u32) -> Result<(), Status> {
        ensure_protocol_version(version)
    }

    fn deployment_fingerprint(&self) -> String {
        let catalog_namespace = self
            .security_catalog
            .as_ref()
            .map(|catalog| catalog.deployment_namespace())
            .unwrap_or_else(|| "unavailable".to_owned());
        security_deployment_fingerprint(&self.config, &catalog_namespace)
    }

    fn acquire_request(&self) -> Result<OwnedSemaphorePermit, Status> {
        self.request_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("management request limit of 64 reached"))
    }

    async fn authenticate_tls_peer(
        &self,
        stream: &TlsStream<TcpStream>,
    ) -> Result<ManagementConnectionInfo, String> {
        let certificate = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|certificates| certificates.first())
            .ok_or_else(|| "management mTLS peer certificate is missing".to_owned())?;
        let certificate_sha256: [u8; 32] = Sha256::digest(certificate.as_ref()).into();
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| "management security catalog is unavailable".to_owned())?;
        catalog
            .refresh()
            .await
            .map_err(|error| format!("management security catalog refresh failed: {error}"))?;
        let identity = match crate::tls::extract_peer_identity(stream) {
            Ok(identity) => identity,
            Err(_) => {
                append_security_audit(
                    catalog.as_ref(),
                    authentication_audit(
                        AuditIdentity::Unverified(format!(
                            "certificate:{}",
                            hex::encode(certificate_sha256)
                        )),
                        false,
                        AuditField::Unknown,
                    ),
                )
                .await?;
                return Err("management client certificate identity is invalid".to_owned());
            }
        };
        if identity.role != rockstream_types::identity::NodeRole::Cli {
            append_security_audit(
                catalog.as_ref(),
                authentication_audit(
                    AuditIdentity::Unverified(identity.to_cn()),
                    false,
                    AuditField::Unknown,
                ),
            )
            .await?;
            return Err("management requires a CLI certificate identity".to_owned());
        }
        let principal = catalog
            .list_security_principals()
            .await
            .map_err(|error| format!("management security catalog read failed: {error}"))?
            .into_iter()
            .find(|principal| {
                principal.enabled
                    && principal.login_methods.iter().any(|method| {
                        matches!(method, rockstream_types::authorization::LoginMethod::Mtls { certificate_sha256: registered } if registered == &certificate_sha256)
                    })
            });
        let Some(principal) = principal else {
            let record = authentication_audit(
                AuditIdentity::Unverified(format!(
                    "certificate:{}",
                    hex::encode(certificate_sha256)
                )),
                false,
                AuditField::Unknown,
            );
            append_security_audit(catalog.as_ref(), record).await?;
            return Err(
                "management client certificate is not mapped to an enabled principal".into(),
            );
        };
        append_security_audit(
            catalog.as_ref(),
            authentication_audit(
                AuditIdentity::Verified(format!("principal:{}", principal.id.0)),
                true,
                AuditField::Known(principal.revision),
            ),
        )
        .await?;
        Ok(ManagementConnectionInfo {
            certificate_sha256,
            principal_id: principal.id,
            closed: Arc::new(AtomicBool::new(false)),
        })
    }

    async fn record_authentication_failure(&self) -> Result<(), String> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| "management security catalog is unavailable".to_owned())?;
        append_security_audit(
            catalog.as_ref(),
            authentication_audit(AuditIdentity::Unknown, false, AuditField::Unknown),
        )
        .await
    }

    async fn authorize<T>(
        &self,
        request: &Request<T>,
        action: SecurityAction,
        scope: PolicyScope,
    ) -> Result<(PrincipalId, u64), Status> {
        self.authorize_actions(request, &[(action, scope)]).await
    }

    async fn authorize_actions<T>(
        &self,
        request: &Request<T>,
        requirements: &[(SecurityAction, PolicyScope)],
    ) -> Result<(PrincipalId, u64), Status> {
        let principal = self.current_principal(request).await?;
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        for (action, scope) in requirements {
            if !crate::authorization::allows(&principal, *action, scope) {
                let scope = serde_json::to_string(scope)
                    .map(|scope| redact_secrets(&scope))
                    .unwrap_or_else(|_| "unknown".to_owned());
                let record = SecurityAuditRecord {
                    format_version: SECURITY_AUDIT_FORMAT_VERSION,
                    event_id: format!("management-denial-{}", uuid::Uuid::new_v4()),
                    timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                    actor: AuditIdentity::Verified(format!("principal:{}", principal.id.0)),
                    target: AuditField::Known(format!("{action:?}")),
                    scope: AuditField::Known(scope),
                    action: SecurityAuditClass::AuthorizationDenial,
                    outcome: SecurityAuditOutcome::Denied,
                    correlation: AuditCorrelation::Unknown,
                    operation_id: AuditField::NotApplicable,
                    policy_revision: AuditField::Known(principal.revision),
                    before_state: AuditField::NotApplicable,
                    after_state: AuditField::NotApplicable,
                };
                append_security_audit(catalog.as_ref(), record)
                    .await
                    .map_err(|_| {
                        required_audit_unavailable(
                            request,
                            "management authorization audit is unavailable",
                        )
                    })?;
                return Err(Status::permission_denied(
                    "management action is not authorized",
                ));
            }
        }
        Ok((principal.id, principal.revision))
    }

    async fn current_principal<T>(
        &self,
        request: &Request<T>,
    ) -> Result<SecurityPrincipal, Status> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let Some(peer) = request.extensions().get::<ManagementConnectionInfo>() else {
            self.record_authentication_failure().await.map_err(|_| {
                Status::unavailable("management authentication audit is unavailable")
            })?;
            return Err(Status::unauthenticated(
                "management mTLS identity is required",
            ));
        };
        catalog
            .refresh()
            .await
            .map_err(|_| Status::unavailable("management security policy is unavailable"))?;
        let principal = catalog
            .get_security_principal(peer.principal_id)
            .await
            .map_err(|_| Status::unavailable("management security policy is unavailable"))?;
        let principal = principal.filter(|principal| {
            principal.enabled
                && principal.login_methods.iter().any(|method| {
                    matches!(method, rockstream_types::authorization::LoginMethod::Mtls { certificate_sha256 } if certificate_sha256 == &peer.certificate_sha256)
                })
        });
        let Some(principal) = principal else {
            let record = authentication_audit(
                AuditIdentity::Unverified(format!("principal:{}", peer.principal_id.0)),
                false,
                AuditField::Unknown,
            );
            append_security_audit(catalog.as_ref(), record)
                .await
                .map_err(|_| {
                    required_audit_unavailable(
                        request,
                        "management authentication audit is unavailable",
                    )
                })?;
            return Err(Status::unauthenticated(
                "management identity is no longer enabled",
            ));
        };
        Ok(principal)
    }

    async fn record_support_artifact_audit<T>(
        &self,
        request: &Request<T>,
        principal_id: PrincipalId,
        policy_revision: u64,
        audit: SupportArtifactAudit<'_>,
    ) -> Result<(), Status> {
        let record = audit.into_record(principal_id, policy_revision)?;
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        append_security_audit(catalog.as_ref(), record)
            .await
            .map_err(|_| {
                required_audit_unavailable(request, "support artifact audit is unavailable")
            })
    }

    async fn support_artifact_content(
        &self,
        node_id: Option<u64>,
        scope: String,
        generated_at_ms: u64,
    ) -> Result<Vec<u8>, Status> {
        let (active_operations, retained_operations) =
            self.operations.counts().await.map_err(store_error)?;
        let node = match node_id {
            Some(node_id) => {
                let worker = self
                    .catalog
                    .get(WorkerId(node_id))
                    .ok_or_else(|| Status::not_found("support artifact scope not found"))?;
                Some(SupportArtifactNode {
                    node_id: worker.worker_id.0.to_string(),
                    role: format!("{:?}", worker.role).to_lowercase(),
                    healthy: worker.healthy,
                    state: if worker.healthy {
                        worker.lifecycle.progress_phase().to_owned()
                    } else {
                        "unhealthy".to_owned()
                    },
                })
            }
            None => None,
        };
        let document = SupportArtifactDocument {
            format_version: 1,
            generated_at_ms,
            scope,
            source_version: format!("rockstream:{}", env!("CARGO_PKG_VERSION")),
            topology_revision: self.catalog.version(),
            active_operations,
            retained_operations,
            node,
        };
        let content = serde_json::to_vec(&document)
            .map_err(|_| Status::internal("support artifact serialization failed"))?;
        if content.len() > MAX_ARTIFACT_BYTES {
            return Err(Status::resource_exhausted(
                "support artifact exceeds the 10 MiB limit",
            ));
        }
        Ok(content)
    }

    async fn fail_support_artifact_generation(
        &self,
        request: &Request<v1::GenerateSupportArtifactRequest>,
        principal_id: PrincipalId,
        policy_revision: u64,
        artifact: (&str, &PolicyScope),
        operation: &OperationRecord,
        phase: &str,
    ) -> Result<(), Status> {
        let before_state = if operation.status() == OperationStatus::Running {
            "generating".to_owned()
        } else {
            format!("{:?}", operation.status()).to_lowercase()
        };
        let audit = SupportArtifactAudit::operation(
            artifact.0,
            artifact.1,
            SecurityAuditClass::AdminOperationCompletion,
            SecurityAuditOutcome::Failure,
            AuditField::Known(before_state),
            AuditField::Known(phase.to_owned()),
        )
        .into_record(principal_id, policy_revision)?;
        let failed = self
            .operations
            .transition_if_with_audit(
                operation.operation_id(),
                operation.status(),
                operation.phase(),
                crate::management_store::OperationUpdate {
                    status: OperationStatus::Failed,
                    updated_at_ms: Utc::now().timestamp_millis().max(1),
                    progress: Some(100),
                    phase: Some(phase.to_owned()),
                    error_code: None,
                    next_steps: if phase == "expired_before_generation" {
                        vec![
                            "Use a new idempotency key to request another support artifact."
                                .to_owned(),
                        ]
                    } else {
                        Vec::new()
                    },
                },
                audit,
            )
            .await
            .map_err(store_error)?;
        self.flush_operation_audit(failed).await.map_err(|_| {
            required_audit_unavailable(request, "support artifact audit is unavailable")
        })?;
        Ok(())
    }

    fn nodes(&self) -> (Vec<WorkerInfo>, String) {
        let version = self.catalog.version();
        (self.catalog.all_workers(), format!("topology:{version}"))
    }

    fn node(worker: WorkerInfo, source_version: String) -> v1::Node {
        let state = if !worker.healthy {
            "unhealthy".to_string()
        } else {
            worker.lifecycle.progress_phase()
        };
        v1::Node {
            node_id: worker.worker_id.0.to_string(),
            address: worker.address,
            state,
            source_version,
            role: format!("{:?}", worker.role).to_lowercase(),
            capacity_headroom: worker.capacity_headroom.0,
            host_id: worker.location.host_id,
            availability_zone: worker.location.availability_zone,
            healthy: worker.healthy,
            registered_at_ms: worker.registered_at_ms,
            lifecycle_state: format!("{:?}", worker.lifecycle).to_lowercase(),
        }
    }

    fn operation(record: OperationRecord, include_result: bool) -> v1::Operation {
        let kind = match record.kind() {
            crate::management_store::OperationKind::DrainWorker => "drain_worker",
            crate::management_store::OperationKind::MigrateShard => "migrate_shard",
            crate::management_store::OperationKind::CreateBackup => "create_backup",
            crate::management_store::OperationKind::GenerateSupportArtifact => {
                "generate_support_artifact"
            }
            crate::management_store::OperationKind::SecurityPrincipalGrants => {
                "security_principal_grants"
            }
            crate::management_store::OperationKind::SecretRotation => "secret_rotation",
        };
        v1::Operation {
            operation_id: record.operation_id().to_owned(),
            kind: kind.to_owned(),
            state: format!("{:?}", record.status()).to_lowercase(),
            started_at: timestamp(record.started_at_ms()),
            updated_at: timestamp(record.updated_at_ms()),
            progress: record
                .progress()
                .map(|value| format!("{value}%"))
                .unwrap_or_default(),
            phase: record.phase().unwrap_or_default().to_owned(),
            error_code: record.error_code().unwrap_or_default().to_owned(),
            next_steps: record.next_steps().to_vec(),
            source_version: format!("operation-record:{}", record.record_version()),
            result_json: if include_result {
                record
                    .result()
                    .and_then(|result| serde_json::to_string(result).ok())
                    .unwrap_or_default()
            } else {
                String::new()
            },
        }
    }

    async fn expire_support_artifact_operation(&self, record: &OperationRecord) {
        let expiry_ms = record
            .started_at_ms()
            .saturating_add(ARTIFACT_TTL.as_millis() as i64);
        let now_ms = Utc::now().timestamp_millis().max(1);
        if now_ms < expiry_ms {
            return;
        }
        let Ok(_permit) = self.support_generation_gate.clone().try_acquire_owned() else {
            return;
        };
        let current = match self.operations.get(record.operation_id()).await {
            Ok(Some(current))
                if matches!(
                    current.status(),
                    OperationStatus::Pending | OperationStatus::Waiting
                ) =>
            {
                current
            }
            Ok(_) => return,
            Err(error) => {
                tracing::warn!(%error, operation_id = record.operation_id(), "support artifact recovery lookup failed");
                return;
            }
        };
        let Some(request) = current.request() else {
            tracing::error!(
                code = %rockstream_types::error_code::RS_0001,
                operation_id = current.operation_id(),
                "support artifact recovery request is missing"
            );
            return;
        };
        let Some(principal_id) = request
            .get("principal_id")
            .and_then(serde_json::Value::as_u64)
            .map(PrincipalId)
        else {
            tracing::error!(
                code = %rockstream_types::error_code::RS_0001,
                operation_id = current.operation_id(),
                "support artifact recovery actor is missing"
            );
            return;
        };
        let scope = match request.get("node_id").and_then(serde_json::Value::as_u64) {
            Some(node_id) => PolicyScope::Node {
                node_id: node_id.to_string(),
            },
            None => PolicyScope::Cluster,
        };
        let Some(_catalog) = self.security_catalog.as_ref() else {
            tracing::error!(
                code = %rockstream_types::error_code::RS_0003,
                operation_id = current.operation_id(),
                "support artifact recovery audit catalog is unavailable"
            );
            return;
        };
        let audit = SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: format!("support-artifact-{}", uuid::Uuid::new_v4()),
            timestamp_ms: now_ms as u64,
            actor: AuditIdentity::Verified(format!("principal:{}", principal_id.0)),
            target: AuditField::Known(format!("support-artifact:{}", current.operation_id())),
            scope: serde_json::to_string(&scope)
                .map(AuditField::Known)
                .unwrap_or(AuditField::Unknown),
            action: SecurityAuditClass::AdminOperationCompletion,
            outcome: SecurityAuditOutcome::Failure,
            correlation: AuditCorrelation::Observed(current.operation_id().to_owned()),
            operation_id: AuditField::Known(current.operation_id().to_owned()),
            policy_revision: AuditField::Unknown,
            before_state: AuditField::Known(format!("{:?}", current.status())),
            after_state: AuditField::Known("expired_before_generation".to_owned()),
        };
        let failed = match self
            .operations
            .transition_if_with_audit(
                current.operation_id(),
                current.status(),
                current.phase(),
                crate::management_store::OperationUpdate {
                    status: OperationStatus::Failed,
                    updated_at_ms: now_ms,
                    progress: Some(100),
                    phase: Some("expired_before_generation".to_owned()),
                    error_code: None,
                    next_steps: vec![
                        "Use a new idempotency key to request another support artifact.".to_owned(),
                    ],
                },
                audit,
            )
            .await
        {
            Ok(failed) => failed,
            Err(error) => {
                tracing::warn!(%error, operation_id = current.operation_id(), "support artifact expiry transition failed");
                return;
            }
        };
        if let Err(error) = self.flush_operation_audit(failed).await {
            tracing::warn!(%error, operation_id = current.operation_id(), "support artifact expiry audit failed");
        }
    }

    async fn reconcile(&self, record: &OperationRecord) {
        if !matches!(
            record.status(),
            crate::management_store::OperationStatus::Pending
                | crate::management_store::OperationStatus::Waiting
        ) {
            return;
        }
        let Some(request) = record.request() else {
            return;
        };
        match record.kind() {
            crate::management_store::OperationKind::DrainWorker => {
                if let (Some(runtime), Some(worker_id)) = (
                    self.drain_runtime.as_ref(),
                    request.get("worker_id").and_then(serde_json::Value::as_u64),
                ) {
                    runtime
                        .schedule(WorkerId(worker_id), record.operation_id().to_owned())
                        .await;
                }
            }
            crate::management_store::OperationKind::MigrateShard => {
                if let (Some(runtime), Some(shard_id), Some(target_node_id)) = (
                    self.migration_runtime.as_ref(),
                    request.get("shard_id").and_then(serde_json::Value::as_u64),
                    request
                        .get("target_node_id")
                        .and_then(serde_json::Value::as_u64),
                ) {
                    runtime
                        .schedule(
                            ShardId(shard_id),
                            WorkerId(target_node_id),
                            record.operation_id().to_owned(),
                        )
                        .await;
                }
            }
            crate::management_store::OperationKind::CreateBackup => {
                if let Some(runtime) = self.backup_runtime.as_ref() {
                    runtime.schedule(record.operation_id().to_owned()).await;
                }
            }
            crate::management_store::OperationKind::GenerateSupportArtifact => {
                self.expire_support_artifact_operation(record).await;
            }
            crate::management_store::OperationKind::SecurityPrincipalGrants => {
                if let Err(error) = self.process_security_principal_grants(record).await {
                    tracing::error!(
                        code = %rockstream_types::error_code::RS_0001,
                        operation_id = record.operation_id(),
                        %error,
                        "security grant operation reconciliation failed"
                    );
                }
            }
            crate::management_store::OperationKind::SecretRotation => {}
        }
    }

    async fn process_security_principal_grants(
        &self,
        record: &OperationRecord,
    ) -> Result<OperationRecord, String> {
        if record.status().is_terminal() {
            return Ok(record.clone());
        }
        let change: SecurityPrincipalGrantChange = serde_json::from_value(
            record
                .request()
                .cloned()
                .ok_or_else(|| "security grant operation request is missing".to_owned())?,
        )
        .map_err(|error| format!("security grant operation request is corrupt: {error}"))?;
        if change.deployment_id != self.deployment_fingerprint() {
            return Ok(record.clone());
        }
        let running = if matches!(
            record.status(),
            OperationStatus::Pending | OperationStatus::Waiting
        ) {
            match self
                .operations
                .transition_if(
                    record.operation_id(),
                    record.status(),
                    record.phase(),
                    crate::management_store::OperationUpdate {
                        status: OperationStatus::Running,
                        updated_at_ms: Utc::now().timestamp_millis(),
                        progress: Some(50),
                        phase: Some("applying_security_policy".to_owned()),
                        error_code: None,
                        next_steps: Vec::new(),
                    },
                )
                .await
            {
                Ok(running) => running,
                Err(OperationStoreError::TransitionConflict(_)) => {
                    return self
                        .operations
                        .get(record.operation_id())
                        .await
                        .map_err(|error| error.to_string())?
                        .ok_or_else(|| "security grant operation disappeared".to_owned());
                }
                Err(error) => return Err(error.to_string()),
            }
        } else {
            return Ok(record.clone());
        };

        match self
            .apply_security_principal_grants(record.operation_id(), &change)
            .await
        {
            Ok(result) => self
                .operations
                .transition_if_with_result(
                    running.operation_id(),
                    OperationStatus::Running,
                    running.phase(),
                    crate::management_store::OperationUpdate {
                        status: OperationStatus::Succeeded,
                        updated_at_ms: Utc::now().timestamp_millis(),
                        progress: Some(100),
                        phase: Some("security_policy_committed".to_owned()),
                        error_code: None,
                        next_steps: Vec::new(),
                    },
                    result,
                )
                .await
                .map_err(|error| error.to_string()),
            Err(reason) => {
                if let Err(audit_error) = self
                    .append_security_operation_failure(record.operation_id(), &change)
                    .await
                {
                    return self
                        .operations
                        .transition_if(
                            running.operation_id(),
                            OperationStatus::Running,
                            running.phase(),
                            crate::management_store::OperationUpdate {
                                status: OperationStatus::Waiting,
                                updated_at_ms: Utc::now().timestamp_millis(),
                                progress: running.progress(),
                                phase: Some("waiting_for_security_audit".to_owned()),
                                error_code: None,
                                next_steps: vec![format!(
                                    "Security audit is unavailable; retry reconciliation: {audit_error}"
                                )],
                            },
                        )
                        .await
                        .map_err(|error| error.to_string());
                }
                let result = serde_json::json!({"status": "failed", "reason": reason});
                self.operations
                    .transition_if_with_result(
                        running.operation_id(),
                        OperationStatus::Running,
                        running.phase(),
                        crate::management_store::OperationUpdate {
                            status: OperationStatus::Failed,
                            updated_at_ms: Utc::now().timestamp_millis(),
                            progress: Some(100),
                            phase: Some("security_policy_rejected".to_owned()),
                            error_code: None,
                            next_steps: vec![
                                "Review current authority and principal revisions before submitting a new mutation."
                                    .to_owned(),
                            ],
                        },
                        result,
                    )
                    .await
                    .map_err(|error| error.to_string())
            }
        }
    }

    async fn ensure_service_principal_create_started(
        &self,
        request: &Request<v1::CreateServicePrincipalRequest>,
        operation_id: &str,
        change: &SecurityPrincipalCreateDigest,
        fingerprint: &str,
    ) -> Result<(), Status> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let event_id = format!("management-service-principal-create-start:{operation_id}");
        catalog.refresh().await.map_err(|_| {
            required_audit_unavailable(request, "service principal audit is unavailable")
        })?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|_| {
                required_audit_unavailable(request, "service principal audit is unavailable")
            })?
        {
            if record.action == SecurityAuditClass::AdminOperationStart
                && record.outcome == SecurityAuditOutcome::Success
                && record.actor
                    == AuditIdentity::Verified(format!("principal:{}", change.grantor_id))
                && record.target
                    == AuditField::Known(format!("principal:{}", change.principal.id.0))
                && record.scope == AuditField::Known("cluster".to_owned())
                && record.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                && record.operation_id == AuditField::Known(operation_id.to_owned())
                && record.policy_revision == AuditField::Known(change.grantor_revision)
                && record.before_state == AuditField::NotApplicable
                && record.after_state == AuditField::Known(format!("request_sha256:{fingerprint}"))
            {
                return Ok(());
            }
            return Err(Status::already_exists(
                "idempotency key is bound to another service-principal request",
            ));
        }
        append_security_audit(
            catalog.as_ref(),
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id,
                timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                actor: AuditIdentity::Verified(format!("principal:{}", change.grantor_id)),
                target: AuditField::Known(format!("principal:{}", change.principal.id.0)),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationStart,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(change.grantor_revision),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(format!("request_sha256:{fingerprint}")),
            },
        )
        .await
        .map_err(|_| required_audit_unavailable(request, "service principal audit is unavailable"))
    }

    async fn apply_service_principal_create(
        &self,
        operation_id: &str,
        change: &SecurityPrincipalCreateDigest,
    ) -> Result<(), Status> {
        if change.deployment_id != self.deployment_fingerprint() {
            return Err(Status::failed_precondition(
                "service principal request belongs to another deployment",
            ));
        }
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let grantor_id = PrincipalId(change.grantor_id);
        let target_id = change.principal.id;
        let grant_event_id = format!("management-service-principal-create:{operation_id}");
        let completion_event_id =
            format!("management-service-principal-create-completion:{operation_id}");
        let actor = AuditIdentity::Verified(format!("principal:{}", grantor_id.0));
        let target = AuditField::Known(format!("principal:{}", target_id.0));
        let after_state = security_principal_policy_state(&change.principal)
            .map_err(|_| Status::internal("failed to encode service principal policy"))?;
        let certificate: [u8; 32] = hex::decode(&change.certificate_sha256)
            .map_err(|_| Status::internal("service principal grantor identity is malformed"))?
            .try_into()
            .map_err(|_| Status::internal("service principal grantor identity is malformed"))?;

        for attempt in 0..rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS {
            catalog
                .refresh()
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?;
            if let Some(record) = catalog
                .get_security_audit_record(&grant_event_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
            {
                let completion = catalog
                    .get_security_audit_record(&completion_event_id)
                    .await
                    .map_err(|_| {
                        Status::unavailable("management security catalog is unavailable")
                    })?;
                let valid_grant = record.action == SecurityAuditClass::GrantChange
                    && record.outcome == SecurityAuditOutcome::Success
                    && record.actor == actor
                    && record.target == target
                    && record.scope == AuditField::Known("cluster".to_owned())
                    && record.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                    && record.operation_id == AuditField::Known(operation_id.to_owned())
                    && record.policy_revision == AuditField::Known(1)
                    && record.before_state == AuditField::NotApplicable
                    && record.after_state == AuditField::Known(after_state.clone());
                let valid_completion = completion.as_ref().is_some_and(|record| {
                    record.action == SecurityAuditClass::AdminOperationCompletion
                        && record.outcome == SecurityAuditOutcome::Success
                        && record.actor == actor
                        && record.target == target
                        && record.scope == AuditField::Known("cluster".to_owned())
                        && record.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                        && record.operation_id == AuditField::Known(operation_id.to_owned())
                        && record.policy_revision == AuditField::Known(1)
                        && record.before_state == AuditField::NotApplicable
                        && record.after_state == AuditField::Known(after_state.clone())
                });
                return if valid_grant && valid_completion {
                    Ok(())
                } else {
                    Err(Status::data_loss(
                        "service principal creation audit does not match its request",
                    ))
                };
            }
            if let Some(record) = catalog
                .get_security_audit_record(&completion_event_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
            {
                if record.action == SecurityAuditClass::AdminOperationCompletion
                    && record.outcome == SecurityAuditOutcome::Failure
                    && record.actor == actor
                    && record.target == target
                    && record.operation_id == AuditField::Known(operation_id.to_owned())
                {
                    return Err(Status::failed_precondition(
                        "service principal creation previously failed; use a new idempotency key",
                    ));
                }
                return Err(Status::data_loss(
                    "service principal creation completion audit is inconsistent",
                ));
            }

            let grantor = catalog
                .get_security_principal(grantor_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
                .ok_or_else(|| Status::failed_precondition("granting principal is unavailable"))?;
            if grantor.revision != change.grantor_revision
                || !has_management_admin(std::slice::from_ref(&grantor))
                || !grantor.login_methods.iter().any(|method| {
                    matches!(method, rockstream_types::authorization::LoginMethod::Mtls { certificate_sha256 } if certificate_sha256 == &certificate)
                })
                || !crate::authorization::allows(
                    &grantor,
                    SecurityAction::GrantManage,
                    &PolicyScope::Cluster,
                )
            {
                return Err(Status::failed_precondition(
                    "grantor authority or reviewed revision is no longer current",
                ));
            }
            let mut principals = catalog
                .list_security_principals()
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?;
            if principals.iter().any(|principal| principal.id == target_id) {
                return Err(Status::already_exists("principal id is already in use"));
            }
            principals.push(change.principal.clone());
            if SecurityPrincipal::validate_unique_login_identities(principals.iter()).is_err() {
                return Err(Status::already_exists("service identity is already in use"));
            }
            if !has_management_admin(&principals) {
                return Err(Status::failed_precondition(
                    "service principal mutation would remove the last management administrator",
                ));
            }
            let timestamp_ms = Utc::now().timestamp_millis().max(1) as u64;
            let grant_audit = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: grant_event_id.clone(),
                timestamp_ms,
                actor: actor.clone(),
                target: target.clone(),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::GrantChange,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(after_state.clone()),
            };
            let completion_audit = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: completion_event_id.clone(),
                timestamp_ms,
                actor: actor.clone(),
                target: target.clone(),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(after_state.clone()),
            };
            let revision = catalog.get_revision().await.checked_add(1).ok_or_else(|| {
                Status::resource_exhausted("security catalog revision is exhausted")
            })?;
            let txn = CatalogTxn::new(
                revision,
                rand::random::<u64>().max(1),
                vec![
                    CatalogMutation::PutSecurityPrincipalForOperation {
                        principal: change.principal.clone(),
                        expected_revision: None,
                        grantor_revision: Some((grantor_id, change.grantor_revision)),
                        operation_id: operation_id.to_owned(),
                        audit: grant_audit,
                    },
                    CatalogMutation::AppendSecurityAudit(completion_audit),
                ],
            )
            .map_err(|_| Status::internal("invalid service principal transaction"))?;
            match catalog.commit_txn(txn).await {
                Ok(_) => return Ok(()),
                Err(rockstream_storage::catalog::CatalogError::OptimisticConflict(_))
                    if attempt + 1
                        < rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS => {}
                Err(rockstream_storage::catalog::CatalogError::InvalidSecurityPolicy(_)) => {
                    return Err(Status::failed_precondition(
                        "service principal conflicts with current security policy",
                    ));
                }
                Err(_) => {
                    return Err(Status::unavailable(
                        "management security catalog is unavailable",
                    ));
                }
            }
        }
        Err(Status::unavailable(
            "security catalog changed too frequently; retry the same idempotency key",
        ))
    }

    async fn append_service_principal_create_failure(
        &self,
        request: &Request<v1::CreateServicePrincipalRequest>,
        operation_id: &str,
        change: &SecurityPrincipalCreateDigest,
    ) -> Result<(), Status> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let event_id = format!("management-service-principal-create-completion:{operation_id}");
        catalog.refresh().await.map_err(|_| {
            required_audit_unavailable(request, "service principal audit is unavailable")
        })?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|_| {
                required_audit_unavailable(request, "service principal audit is unavailable")
            })?
        {
            if record.action == SecurityAuditClass::AdminOperationCompletion
                && record.outcome == SecurityAuditOutcome::Failure
                && record.actor
                    == AuditIdentity::Verified(format!("principal:{}", change.grantor_id))
                && record.target
                    == AuditField::Known(format!("principal:{}", change.principal.id.0))
                && record.operation_id == AuditField::Known(operation_id.to_owned())
            {
                return Ok(());
            }
            return Err(Status::data_loss(
                "service principal completion audit is inconsistent",
            ));
        }
        append_security_audit(
            catalog.as_ref(),
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id,
                timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                actor: AuditIdentity::Verified(format!("principal:{}", change.grantor_id)),
                target: AuditField::Known(format!("principal:{}", change.principal.id.0)),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Failure,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(change.grantor_revision),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known("rejected".to_owned()),
            },
        )
        .await
        .map_err(|_| required_audit_unavailable(request, "service principal audit is unavailable"))
    }

    async fn ensure_security_principal_delete_started(
        &self,
        request: &Request<v1::DeleteSecurityPrincipalRequest>,
        operation_id: &str,
        change: &SecurityPrincipalDeleteDigest,
        fingerprint: &str,
    ) -> Result<(), Status> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let event_id = format!("management-principal-delete-start:{operation_id}");
        let valid_start = |record: &SecurityAuditRecord| {
            record.action == SecurityAuditClass::AdminOperationStart
                && record.outcome == SecurityAuditOutcome::Success
                && record.actor
                    == AuditIdentity::Verified(format!("principal:{}", change.grantor_id))
                && record.target == AuditField::Known(format!("principal:{}", change.principal_id))
                && record.scope == AuditField::Known("cluster".to_owned())
                && record.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                && record.operation_id == AuditField::Known(operation_id.to_owned())
                && record.policy_revision == AuditField::Known(change.grantor_revision)
                && record.before_state == AuditField::NotApplicable
                && record.after_state == AuditField::Known(format!("request_sha256:{fingerprint}"))
        };
        catalog.refresh().await.map_err(|_| {
            required_audit_unavailable(request, "principal deletion audit is unavailable")
        })?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|_| {
                required_audit_unavailable(request, "principal deletion audit is unavailable")
            })?
        {
            if valid_start(&record) {
                return Ok(());
            }
            return Err(Status::already_exists(
                "idempotency key is bound to another principal-deletion request",
            ));
        }
        let start_record = SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: event_id.clone(),
            timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
            actor: AuditIdentity::Verified(format!("principal:{}", change.grantor_id)),
            target: AuditField::Known(format!("principal:{}", change.principal_id)),
            scope: AuditField::Known("cluster".to_owned()),
            action: SecurityAuditClass::AdminOperationStart,
            outcome: SecurityAuditOutcome::Success,
            correlation: AuditCorrelation::Observed(operation_id.to_owned()),
            operation_id: AuditField::Known(operation_id.to_owned()),
            policy_revision: AuditField::Known(change.grantor_revision),
            before_state: AuditField::NotApplicable,
            after_state: AuditField::Known(format!("request_sha256:{fingerprint}")),
        };
        if append_security_audit(catalog.as_ref(), start_record)
            .await
            .is_ok()
        {
            return Ok(());
        }
        catalog.refresh().await.map_err(|_| {
            required_audit_unavailable(request, "principal deletion audit is unavailable")
        })?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|_| {
                required_audit_unavailable(request, "principal deletion audit is unavailable")
            })?
        {
            if valid_start(&record) {
                return Ok(());
            }
            return Err(Status::already_exists(
                "idempotency key is bound to another principal-deletion request",
            ));
        }
        Err(required_audit_unavailable(
            request,
            "principal deletion audit is unavailable",
        ))
    }

    async fn apply_security_principal_delete(
        &self,
        operation_id: &str,
        change: &SecurityPrincipalDeleteDigest,
    ) -> Result<u64, Status> {
        if change.deployment_id != self.deployment_fingerprint() {
            return Err(Status::failed_precondition(
                "principal deletion request belongs to another deployment",
            ));
        }
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let expected_deleted_revision =
            change.expected_revision.checked_add(1).ok_or_else(|| {
                Status::resource_exhausted("security principal revision is exhausted")
            })?;
        let grantor_id = PrincipalId(change.grantor_id);
        let principal_id = PrincipalId(change.principal_id);
        let grant_event_id = format!("management-principal-delete:{operation_id}");
        let completion_event_id = format!("management-principal-delete-completion:{operation_id}");
        let actor = AuditIdentity::Verified(format!("principal:{}", grantor_id.0));
        let target = AuditField::Known(format!("principal:{}", principal_id.0));
        let certificate: [u8; 32] = hex::decode(&change.certificate_sha256)
            .map_err(|_| Status::internal("principal deletion grantor identity is malformed"))?
            .try_into()
            .map_err(|_| Status::internal("principal deletion grantor identity is malformed"))?;

        for attempt in 0..rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS {
            catalog
                .refresh()
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?;
            if let Some(record) = catalog
                .get_security_audit_record(&grant_event_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
            {
                let completion = catalog
                    .get_security_audit_record(&completion_event_id)
                    .await
                    .map_err(|_| {
                        Status::unavailable("management security catalog is unavailable")
                    })?;
                let expected_before_prefix =
                    format!("revision={};policy=", change.expected_revision);
                let operation_id_value = match &record.operation_id {
                    AuditField::Known(value) => value.parse::<u64>().ok().filter(|id| *id > 0),
                    _ => None,
                };
                let valid_grant = record.action == SecurityAuditClass::GrantChange
                    && record.outcome == SecurityAuditOutcome::Success
                    && record.actor == actor
                    && record.target == target
                    && record.scope == AuditField::Known("cluster".to_owned())
                    && record.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                    && operation_id_value.is_some()
                    && record.policy_revision == AuditField::Known(expected_deleted_revision)
                    && matches!(&record.before_state, AuditField::Known(state) if state.starts_with(&expected_before_prefix))
                    && record.after_state == AuditField::NotApplicable;
                let valid_completion = completion.as_ref().is_some_and(|completion| {
                    completion.action == SecurityAuditClass::AdminOperationCompletion
                        && completion.outcome == SecurityAuditOutcome::Success
                        && completion.actor == actor
                        && completion.target == target
                        && completion.scope == AuditField::Known("cluster".to_owned())
                        && completion.correlation
                            == AuditCorrelation::Observed(operation_id.to_owned())
                        && completion.operation_id == record.operation_id
                        && completion.policy_revision
                            == AuditField::Known(expected_deleted_revision)
                        && completion.before_state == record.before_state
                        && completion.after_state == AuditField::Known("deleted".to_owned())
                });
                return if valid_grant && valid_completion {
                    operation_id_value.ok_or_else(|| {
                        Status::data_loss("principal deletion audit operation ID is invalid")
                    })
                } else {
                    Err(Status::data_loss(
                        "principal deletion audit does not match its request",
                    ))
                };
            }
            if let Some(completion) = catalog
                .get_security_audit_record(&completion_event_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
            {
                if completion.action == SecurityAuditClass::AdminOperationCompletion
                    && completion.outcome == SecurityAuditOutcome::Failure
                    && completion.event_id == completion_event_id
                    && completion.actor == actor
                    && completion.target == target
                    && completion.scope == AuditField::Known("cluster".to_owned())
                    && completion.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                    && completion.operation_id == AuditField::Known(operation_id.to_owned())
                    && completion.policy_revision == AuditField::Known(change.expected_revision)
                    && completion.before_state == AuditField::NotApplicable
                    && completion.after_state == AuditField::Known("rejected".to_owned())
                {
                    return Err(Status::failed_precondition(
                        "principal deletion previously failed; use a new idempotency key",
                    ));
                }
                return Err(Status::data_loss(
                    "principal deletion completion audit is inconsistent",
                ));
            }

            let grantor = catalog
                .get_security_principal(grantor_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
                .ok_or_else(|| Status::failed_precondition("granting principal is unavailable"))?;
            if grantor.revision != change.grantor_revision
                || !has_management_admin(std::slice::from_ref(&grantor))
                || !grantor.login_methods.iter().any(|method| {
                    matches!(method, rockstream_types::authorization::LoginMethod::Mtls { certificate_sha256 } if certificate_sha256 == &certificate)
                })
                || !crate::authorization::allows(
                    &grantor,
                    SecurityAction::GrantManage,
                    &PolicyScope::Cluster,
                )
            {
                return Err(Status::failed_precondition(
                    "grantor authority or reviewed revision is no longer current",
                ));
            }
            let principal = catalog
                .get_security_principal(principal_id)
                .await
                .map_err(|_| Status::unavailable("management security catalog is unavailable"))?
                .ok_or_else(|| Status::not_found("security principal was not found"))?;
            if principal.revision != change.expected_revision {
                return Err(Status::failed_precondition(
                    "security principal revision is no longer current",
                ));
            }
            let before_state = security_principal_policy_state(&principal)
                .map_err(|_| Status::internal("failed to encode security principal policy"))?;
            let principals = catalog
                .list_security_principals()
                .await
                .map_err(|_| Status::unavailable("management security policy is unavailable"))?
                .into_iter()
                .filter(|candidate| candidate.id != principal_id)
                .collect::<Vec<_>>();
            if !has_management_admin(&principals) {
                return Err(Status::failed_precondition(
                    "principal deletion would remove the last management administrator",
                ));
            }

            let catalog_operation_id = rand::random::<u64>().max(1);
            let catalog_operation_id_string = catalog_operation_id.to_string();
            let timestamp_ms = Utc::now().timestamp_millis().max(1) as u64;
            let grant_audit = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: grant_event_id.clone(),
                timestamp_ms,
                actor: actor.clone(),
                target: target.clone(),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::GrantChange,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(catalog_operation_id_string.clone()),
                policy_revision: AuditField::Known(expected_deleted_revision),
                before_state: AuditField::Known(before_state.clone()),
                after_state: AuditField::NotApplicable,
            };
            let completion_audit = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: completion_event_id.clone(),
                timestamp_ms,
                actor: actor.clone(),
                target: target.clone(),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(catalog_operation_id_string),
                policy_revision: AuditField::Known(expected_deleted_revision),
                before_state: AuditField::Known(before_state),
                after_state: AuditField::Known("deleted".to_owned()),
            };
            let revision = catalog.get_revision().await.checked_add(1).ok_or_else(|| {
                Status::resource_exhausted("security catalog revision is exhausted")
            })?;
            let txn = CatalogTxn::new(
                revision,
                catalog_operation_id,
                vec![
                    CatalogMutation::DeleteSecurityPrincipal {
                        principal_id,
                        expected_revision: change.expected_revision,
                        grantor_revision: Some((grantor_id, change.grantor_revision)),
                        audit: grant_audit,
                    },
                    CatalogMutation::AppendSecurityAudit(completion_audit),
                ],
            )
            .map_err(|_| Status::internal("invalid principal deletion transaction"))?;
            match catalog.commit_txn(txn).await {
                Ok(_) => return Ok(catalog_operation_id),
                Err(rockstream_storage::catalog::CatalogError::OptimisticConflict(_))
                    if attempt + 1
                        < rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS => {}
                Err(rockstream_storage::catalog::CatalogError::InvalidSecurityPolicy(_)) => {
                    return Err(Status::failed_precondition(
                        "principal deletion conflicts with current security policy",
                    ));
                }
                Err(_) => {
                    return Err(Status::unavailable(
                        "management security catalog is unavailable",
                    ));
                }
            }
        }
        Err(Status::unavailable(
            "security catalog changed too frequently; retry the same idempotency key",
        ))
    }

    async fn append_security_principal_delete_failure(
        &self,
        request: &Request<v1::DeleteSecurityPrincipalRequest>,
        operation_id: &str,
        change: &SecurityPrincipalDeleteDigest,
    ) -> Result<(), Status> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let event_id = format!("management-principal-delete-completion:{operation_id}");
        catalog.refresh().await.map_err(|_| {
            required_audit_unavailable(request, "principal deletion audit is unavailable")
        })?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|_| {
                required_audit_unavailable(request, "principal deletion audit is unavailable")
            })?
        {
            if record.action == SecurityAuditClass::AdminOperationCompletion
                && record.outcome == SecurityAuditOutcome::Failure
                && record.event_id == event_id
                && record.actor
                    == AuditIdentity::Verified(format!("principal:{}", change.grantor_id))
                && record.target == AuditField::Known(format!("principal:{}", change.principal_id))
                && record.scope == AuditField::Known("cluster".to_owned())
                && record.correlation == AuditCorrelation::Observed(operation_id.to_owned())
                && record.operation_id == AuditField::Known(operation_id.to_owned())
                && record.policy_revision == AuditField::Known(change.expected_revision)
                && record.before_state == AuditField::NotApplicable
                && record.after_state == AuditField::Known("rejected".to_owned())
            {
                return Ok(());
            }
            return Err(Status::data_loss(
                "principal deletion completion audit is inconsistent",
            ));
        }
        append_security_audit(
            catalog.as_ref(),
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id,
                timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                actor: AuditIdentity::Verified(format!("principal:{}", change.grantor_id)),
                target: AuditField::Known(format!("principal:{}", change.principal_id)),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Failure,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(change.expected_revision),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known("rejected".to_owned()),
            },
        )
        .await
        .map_err(|_| required_audit_unavailable(request, "principal deletion audit is unavailable"))
    }

    async fn apply_security_principal_grants(
        &self,
        operation_id: &str,
        change: &SecurityPrincipalGrantChange,
    ) -> Result<serde_json::Value, String> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| "management security catalog is unavailable".to_owned())?;
        let expected_new_revision = change
            .expected_revision
            .checked_add(1)
            .ok_or_else(|| "security principal revision is exhausted".to_owned())?;
        let event_id = format!("management-security-grants:{operation_id}");
        catalog.refresh().await.map_err(|error| error.to_string())?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|error| error.to_string())?
        {
            if record.action != SecurityAuditClass::GrantChange
                || record.outcome != SecurityAuditOutcome::Success
                || record.actor
                    != AuditIdentity::Verified(format!("principal:{}", change.grantor_id))
                || record.operation_id != AuditField::Known(operation_id.to_owned())
                || record.target != AuditField::Known(format!("principal:{}", change.principal_id))
                || record.policy_revision != AuditField::Known(expected_new_revision)
            {
                return Err("security grant operation audit identity does not match".to_owned());
            }
            return security_principal_grant_result(change, expected_new_revision);
        }

        let grantor_id = PrincipalId(change.grantor_id);
        let target_id = PrincipalId(change.principal_id);
        let certificate = hex::decode(&change.certificate_sha256)
            .map_err(|_| "security grant operation certificate identity is malformed".to_owned())?;
        let certificate: [u8; 32] = certificate
            .try_into()
            .map_err(|_| "security grant operation certificate identity is malformed".to_owned())?;
        self.ensure_security_operation_started(operation_id, change)
            .await?;
        for attempt in 0..rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS {
            catalog.refresh().await.map_err(|error| error.to_string())?;
            let grantor = catalog
                .get_security_principal(grantor_id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "granting principal is unavailable".to_owned())?;
            if grantor.revision != change.grantor_revision
                || !has_management_admin(std::slice::from_ref(&grantor))
                || !grantor.login_methods.iter().any(|method| {
                    matches!(method, rockstream_types::authorization::LoginMethod::Mtls { certificate_sha256 } if certificate_sha256 == &certificate)
                })
                || !crate::authorization::allows(
                    &grantor,
                    SecurityAction::GrantManage,
                    &PolicyScope::Cluster,
                )
            {
                return Err(
                    "RS-2401: grantor authority or reviewed revision is no longer current".into(),
                );
            }
            let mut target = catalog
                .get_security_principal(target_id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "security principal was not found".to_owned())?;
            if target.revision != change.expected_revision {
                return Err(format!(
                    "RS-2008: security principal revision changed from {} to {}; review the current grants",
                    change.expected_revision, target.revision
                ));
            }
            let before_state = security_principal_policy_state(&target)?;
            target.revision = expected_new_revision;
            target.preset_grants = change.preset_grants.clone();
            target.scoped_grants = change.scoped_grants.clone();
            target.validate().map_err(|error| error.to_string())?;
            let mut principals = catalog
                .list_security_principals()
                .await
                .map_err(|error| error.to_string())?;
            let changed_target = principals
                .iter_mut()
                .find(|principal| principal.id == target_id)
                .ok_or_else(|| "security principal was not found".to_owned())?;
            *changed_target = target.clone();
            if !has_management_admin(&principals) {
                return Err(
                    "RS-2401: grant mutation would remove the last mTLS management administrator"
                        .into(),
                );
            }
            let after_state = security_principal_policy_state(&target)?;
            let timestamp_ms = Utc::now().timestamp_millis().max(1) as u64;
            let audit = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: event_id.clone(),
                timestamp_ms,
                actor: AuditIdentity::Verified(format!("principal:{}", grantor_id.0)),
                target: AuditField::Known(format!("principal:{}", target_id.0)),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::GrantChange,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(target.revision),
                before_state: AuditField::Known(before_state.clone()),
                after_state: AuditField::Known(after_state.clone()),
            };
            let completion = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!("management-security-grants-completion:{operation_id}"),
                timestamp_ms,
                actor: audit.actor.clone(),
                target: audit.target.clone(),
                scope: audit.scope.clone(),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Success,
                correlation: audit.correlation.clone(),
                operation_id: audit.operation_id.clone(),
                policy_revision: audit.policy_revision.clone(),
                before_state: audit.before_state.clone(),
                after_state: audit.after_state.clone(),
            };
            let revision = catalog
                .get_revision()
                .await
                .checked_add(1)
                .ok_or_else(|| "security catalog revision is exhausted".to_owned())?;
            let txn = CatalogTxn::new(
                revision,
                rand::random::<u64>().max(1),
                vec![
                    CatalogMutation::PutSecurityPrincipalForOperation {
                        principal: target,
                        expected_revision: Some(change.expected_revision),
                        grantor_revision: Some((grantor_id, change.grantor_revision)),
                        operation_id: operation_id.to_owned(),
                        audit,
                    },
                    CatalogMutation::AppendSecurityAudit(completion),
                ],
            )
            .map_err(|error| error.to_string())?;
            match catalog.commit_txn(txn).await {
                Ok(_) => return security_principal_grant_result(change, expected_new_revision),
                Err(rockstream_storage::catalog::CatalogError::OptimisticConflict(_))
                    if attempt + 1
                        < rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        Err("security grant mutation conflicted with another catalog update".to_owned())
    }

    async fn ensure_security_operation_started(
        &self,
        operation_id: &str,
        change: &SecurityPrincipalGrantChange,
    ) -> Result<(), String> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| "management security catalog is unavailable".to_owned())?;
        let event_id = format!("management-security-grants-start:{operation_id}");
        catalog.refresh().await.map_err(|error| error.to_string())?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|error| error.to_string())?
        {
            if record.action == SecurityAuditClass::AdminOperationStart
                && record.outcome == SecurityAuditOutcome::Success
                && record.actor
                    == AuditIdentity::Verified(format!("principal:{}", change.grantor_id))
                && record.target == AuditField::Known(format!("principal:{}", change.principal_id))
                && record.operation_id == AuditField::Known(operation_id.to_owned())
            {
                return Ok(());
            }
            return Err("security operation start audit identity does not match".to_owned());
        }
        append_security_audit(
            catalog.as_ref(),
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id,
                timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                actor: AuditIdentity::Verified(format!("principal:{}", change.grantor_id)),
                target: AuditField::Known(format!("principal:{}", change.principal_id)),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationStart,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(change.grantor_revision),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::NotApplicable,
            },
        )
        .await
    }

    async fn append_security_operation_failure(
        &self,
        operation_id: &str,
        change: &SecurityPrincipalGrantChange,
    ) -> Result<(), String> {
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| "management security catalog is unavailable".to_owned())?;
        let event_id = format!("management-security-grants-completion:{operation_id}");
        catalog.refresh().await.map_err(|error| error.to_string())?;
        if let Some(record) = catalog
            .get_security_audit_record(&event_id)
            .await
            .map_err(|error| error.to_string())?
        {
            if record.action == SecurityAuditClass::AdminOperationCompletion
                && record.outcome == SecurityAuditOutcome::Failure
                && record.operation_id == AuditField::Known(operation_id.to_owned())
            {
                return Ok(());
            }
            return Err("security operation completion audit identity does not match".to_owned());
        }
        append_security_audit(
            catalog.as_ref(),
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id,
                timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                actor: AuditIdentity::Verified(format!("principal:{}", change.grantor_id)),
                target: AuditField::Known(format!("principal:{}", change.principal_id)),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Failure,
                correlation: AuditCorrelation::Observed(operation_id.to_owned()),
                operation_id: AuditField::Known(operation_id.to_owned()),
                policy_revision: AuditField::Known(change.grantor_revision),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::NotApplicable,
            },
        )
        .await
    }
}

fn authentication_audit(
    actor: AuditIdentity,
    success: bool,
    policy_revision: AuditField<u64>,
) -> SecurityAuditRecord {
    SecurityAuditRecord {
        format_version: SECURITY_AUDIT_FORMAT_VERSION,
        event_id: format!("management-authn-{}", uuid::Uuid::new_v4()),
        timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
        actor,
        target: AuditField::Known("management-api".to_owned()),
        scope: AuditField::NotApplicable,
        action: if success {
            SecurityAuditClass::AuthenticationSuccess
        } else {
            SecurityAuditClass::AuthenticationFailure
        },
        outcome: if success {
            SecurityAuditOutcome::Success
        } else {
            SecurityAuditOutcome::Failure
        },
        correlation: AuditCorrelation::Unknown,
        operation_id: AuditField::NotApplicable,
        policy_revision,
        before_state: AuditField::NotApplicable,
        after_state: AuditField::NotApplicable,
    }
}

pub(crate) async fn append_security_audit(
    store: &dyn CatalogStore,
    record: SecurityAuditRecord,
) -> Result<(), String> {
    let transaction_id = rand::random::<u64>().max(1);
    for attempt in 0..rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS {
        store.refresh().await.map_err(|error| {
            rockstream_types::metrics::set_security_audit_degraded(true);
            format!("management security audit refresh failed: {error}")
        })?;
        let revision = store.get_revision().await.checked_add(1).ok_or_else(|| {
            rockstream_types::metrics::set_security_audit_degraded(true);
            "management security catalog revision exhausted".to_owned()
        })?;
        let transaction = CatalogTxn::new(
            revision,
            transaction_id,
            vec![CatalogMutation::AppendSecurityAudit(record.clone())],
        )
        .map_err(|error| {
            rockstream_types::metrics::set_security_audit_degraded(true);
            format!("management security audit transaction failed: {error}")
        })?;
        match store.commit_txn(transaction).await {
            Ok(_) => {
                rockstream_types::metrics::set_security_audit_degraded(false);
                return Ok(());
            }
            Err(rockstream_storage::catalog::CatalogError::OptimisticConflict(_))
                if attempt + 1 < rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS =>
            {
                continue;
            }
            Err(error) => {
                rockstream_types::metrics::set_security_audit_degraded(true);
                return Err(format!(
                    "RS-0003: management security audit commit failed: {error}"
                ));
            }
        }
    }
    rockstream_types::metrics::set_security_audit_degraded(true);
    Err("RS-0003: management security audit retry was exhausted".to_owned())
}

pub struct ManagementServiceHandle {
    pub addr: SocketAddr,
    shutdown_tx: broadcast::Sender<()>,
}

impl ManagementServiceHandle {
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}

fn timestamp(epoch_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(epoch_ms)
        .map(|value| value.to_rfc3339_opts(SecondsFormat::Millis, true))
        .unwrap_or_else(|| format!("unix-ms:{epoch_ms}"))
}

fn encode_policy<T: Serialize>(value: &T) -> Result<String, Status> {
    serde_json::to_string(value)
        .map_err(|_| Status::internal("failed to encode security policy metadata"))
}

fn security_principal_response(
    principal: SecurityPrincipal,
) -> Result<v1::SecurityPrincipal, Status> {
    let mut effective = Vec::new();
    for grant in &principal.preset_grants {
        for action in grant.preset.actions() {
            let permission = (*action, grant.scope.clone());
            if !effective.contains(&permission) {
                effective.push(permission);
            }
        }
    }
    for grant in &principal.scoped_grants {
        let permission = (grant.action, grant.scope.clone());
        if !effective.contains(&permission) {
            effective.push(permission);
        }
    }
    Ok(v1::SecurityPrincipal {
        principal_id: principal.id.0,
        display_name: principal.display_name,
        enabled: principal.enabled,
        revision: principal.revision,
        preset_grants: principal
            .preset_grants
            .into_iter()
            .map(|grant| {
                Ok(v1::SecurityPresetGrant {
                    preset: encode_policy(&grant.preset)?.trim_matches('"').to_owned(),
                    scope_json: encode_policy(&grant.scope)?,
                })
            })
            .collect::<Result<_, Status>>()?,
        scoped_grants: principal
            .scoped_grants
            .into_iter()
            .map(|grant| {
                Ok(v1::SecurityActionGrant {
                    action: encode_policy(&grant.action)?.trim_matches('"').to_owned(),
                    scope_json: encode_policy(&grant.scope)?,
                })
            })
            .collect::<Result<_, Status>>()?,
        effective_permissions: effective
            .into_iter()
            .map(|(action, scope)| {
                Ok(v1::SecurityActionGrant {
                    action: encode_policy(&action)?.trim_matches('"').to_owned(),
                    scope_json: encode_policy(&scope)?,
                })
            })
            .collect::<Result<_, Status>>()?,
        service_ids: principal
            .login_methods
            .iter()
            .filter_map(|method| match method {
                rockstream_types::authorization::LoginMethod::Service { service_id } => {
                    Some(service_id.clone())
                }
                _ => None,
            })
            .collect(),
    })
}

fn security_principal_create_fingerprint(
    change: &SecurityPrincipalCreateDigest,
) -> Result<String, Status> {
    let bytes = serde_json::to_vec(change)
        .map_err(|_| Status::internal("failed to fingerprint service principal request"))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn security_principal_delete_fingerprint(
    change: &SecurityPrincipalDeleteDigest,
) -> Result<String, Status> {
    let bytes = serde_json::to_vec(change)
        .map_err(|_| Status::internal("failed to fingerprint principal deletion request"))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn security_principal_policy_state(principal: &SecurityPrincipal) -> Result<String, String> {
    let policy = serde_json::to_string(&(
        principal.enabled,
        &principal.preset_grants,
        &principal.scoped_grants,
    ))
    .map_err(|error| error.to_string())?;
    Ok(format!("revision={};policy={policy}", principal.revision))
}

fn security_principal_grant_result(
    change: &SecurityPrincipalGrantChange,
    revision: u64,
) -> Result<serde_json::Value, String> {
    let mut effective_permissions = Vec::new();
    for grant in &change.preset_grants {
        for action in grant.preset.actions() {
            let permission = ScopedActionGrant {
                action: *action,
                scope: grant.scope.clone(),
            };
            if !effective_permissions.contains(&permission) {
                effective_permissions.push(permission);
            }
        }
    }
    for grant in &change.scoped_grants {
        if !effective_permissions.contains(grant) {
            effective_permissions.push(grant.clone());
        }
    }
    let result = serde_json::to_value(SecurityPrincipalGrantResult {
        principal_id: change.principal_id,
        revision,
        preset_grants: change.preset_grants.clone(),
        scoped_grants: change.scoped_grants.clone(),
        effective_permissions,
    })
    .map_err(|error| error.to_string())?;
    if serde_json::to_vec(&result)
        .map_err(|error| error.to_string())?
        .len()
        > MAX_MESSAGE_BYTES.saturating_sub(1024)
    {
        return Err("security grant result exceeds the management message limit".to_owned());
    }
    Ok(result)
}

fn page_size(requested: u32) -> Result<usize, Status> {
    let size = if requested == 0 {
        DEFAULT_PAGE_SIZE
    } else {
        requested as usize
    };
    if size > MAX_OPERATION_PAGE_SIZE {
        return Err(Status::invalid_argument(format!(
            "page size must be between 1 and {MAX_OPERATION_PAGE_SIZE}"
        )));
    }
    Ok(size)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SecurityAuditPageToken {
    version: u8,
    from_timestamp_ms: Option<u64>,
    to_timestamp_ms: Option<u64>,
    after_timestamp_ms: u64,
    after_event_id: String,
}

fn security_audit_page_cursor(
    token: &str,
    from_timestamp_ms: Option<u64>,
    to_timestamp_ms: Option<u64>,
) -> Result<Option<(u64, String)>, Status> {
    if token.is_empty() {
        return Ok(None);
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Status::invalid_argument("invalid page token"))?;
    let cursor: SecurityAuditPageToken = serde_json::from_slice(&decoded)
        .map_err(|_| Status::invalid_argument("invalid page token"))?;
    if cursor.version != 1
        || cursor.from_timestamp_ms != from_timestamp_ms
        || cursor.to_timestamp_ms != to_timestamp_ms
        || cursor.after_timestamp_ms == 0
        || cursor.after_event_id.trim().is_empty()
        || from_timestamp_ms.is_some_and(|from| cursor.after_timestamp_ms < from)
        || to_timestamp_ms.is_some_and(|to| cursor.after_timestamp_ms > to)
    {
        return Err(Status::invalid_argument("invalid page token"));
    }
    Ok(Some((cursor.after_timestamp_ms, cursor.after_event_id)))
}

fn security_audit_page_token(
    record: &SecurityAuditRecord,
    from_timestamp_ms: Option<u64>,
    to_timestamp_ms: Option<u64>,
) -> Result<String, Status> {
    let cursor = SecurityAuditPageToken {
        version: 1,
        from_timestamp_ms,
        to_timestamp_ms,
        after_timestamp_ms: record.timestamp_ms,
        after_event_id: record.event_id.clone(),
    };
    serde_json::to_vec(&cursor)
        .map(|cursor| URL_SAFE_NO_PAD.encode(cursor))
        .map_err(|_| Status::internal("security audit page token could not be encoded"))
}

fn page<T>(items: Vec<T>, size: usize, token: &str) -> Result<(Vec<T>, String), Status> {
    let offset = if token.is_empty() {
        0
    } else {
        token
            .parse::<usize>()
            .map_err(|_| Status::invalid_argument("invalid page token"))?
    };
    if offset > items.len() {
        return Err(Status::invalid_argument("invalid page token"));
    }
    let end = offset.saturating_add(size).min(items.len());
    let next = if end < items.len() {
        end.to_string()
    } else {
        String::new()
    };
    Ok((items.into_iter().skip(offset).take(size).collect(), next))
}

fn store_error(error: OperationStoreError) -> Status {
    match error {
        OperationStoreError::NotFound(id) => Status::not_found(format!("operation {id} not found")),
        OperationStoreError::InvalidPageToken | OperationStoreError::InvalidPageSize => {
            Status::invalid_argument(error.to_string())
        }
        OperationStoreError::ActiveLimit
        | OperationStoreError::RetainedLimit
        | OperationStoreError::HistoryLimit
        | OperationStoreError::TransitionLimit(_) => Status::resource_exhausted(error.to_string()),
        OperationStoreError::IdempotencyConflict { .. } => {
            Status::already_exists(error.to_string())
        }
        OperationStoreError::IdempotencyExpired { .. } => {
            Status::failed_precondition(error.to_string())
        }
        OperationStoreError::TransitionConflict(_) => {
            Status::failed_precondition(error.to_string())
        }
        _ => Status::unavailable(error.to_string()),
    }
}

fn flatten_config(prefix: &str, value: &toml::Value, values: &mut Vec<v1::ConfigValue>) {
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten_config(&path, child, values);
            }
        }
        _ => {
            let raw = value.to_string();
            let sensitive_key = ["password", "secret", "token", "private_key", "access_key"]
                .iter()
                .any(|key| prefix.to_ascii_lowercase().contains(key));
            let redacted_value = redact_secrets(&raw);
            let redacted = sensitive_key || redacted_value != raw;
            values.push(v1::ConfigValue {
                key: prefix.to_owned(),
                value: if sensitive_key {
                    "[REDACTED]".to_owned()
                } else {
                    redacted_value
                },
                redacted,
            });
        }
    }
}

#[tonic::async_trait]
impl v1::management_service_server::ManagementService for ManagementService {
    type DownloadSupportArtifactStream =
        Pin<Box<dyn Stream<Item = Result<v1::DownloadSupportArtifactChunk, Status>> + Send>>;

    async fn get_cluster_status(
        &self,
        request: Request<v1::GetClusterStatusRequest>,
    ) -> Result<Response<v1::GetClusterStatusResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::ClusterObserve,
            PolicyScope::Cluster,
        )
        .await?;
        let (workers, source_version) = self.nodes();
        let mut nodes = workers
            .into_iter()
            .map(|worker| Self::node(worker, source_version.clone()))
            .collect::<Vec<_>>();
        nodes.sort_by(|left, right| left.node_id.cmp(&right.node_id));
        let (active_operations, retained_operations) =
            self.operations.counts().await.map_err(store_error)?;
        let mut ack_waiter_fill = 0u32;
        let mut ack_waiter_capacity = 0u32;
        for waiters in [&self.migration_waiters, &self.backup_waiters]
            .into_iter()
            .flatten()
        {
            ack_waiter_fill += waiters.lock().await.len() as u32;
            ack_waiter_capacity += MAX_MANAGEMENT_ACK_WAITERS as u32;
        }
        let state = if self.catalog.healthy_workers().is_empty() {
            "unknown"
        } else if self
            .catalog
            .all_workers()
            .iter()
            .any(|worker| !worker.healthy)
        {
            "degraded"
        } else {
            "healthy"
        };
        Ok(Response::new(v1::GetClusterStatusResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version,
            state: state.to_owned(),
            nodes,
            active_operations: active_operations as u32,
            retained_operations: retained_operations as u32,
            request_fill: (MAX_MANAGEMENT_REQUESTS - self.request_gate.available_permits()) as u32,
            request_capacity: MAX_MANAGEMENT_REQUESTS as u32,
            ack_waiter_fill,
            ack_waiter_capacity,
        }))
    }

    async fn list_nodes(
        &self,
        request: Request<v1::ListNodesRequest>,
    ) -> Result<Response<v1::ListNodesResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::ClusterObserve,
            PolicyScope::Cluster,
        )
        .await?;
        let request = request.into_inner();
        let size = page_size(request.page_size)?;
        let (workers, source_version) = self.nodes();
        let mut nodes = workers
            .into_iter()
            .map(|worker| Self::node(worker, source_version.clone()))
            .collect::<Vec<_>>();
        nodes.sort_by(|left, right| left.node_id.cmp(&right.node_id));
        let (items, next_page_token) = page(nodes, size, &request.page_token)?;
        Ok(Response::new(v1::ListNodesResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version,
            nodes: items,
            next_page_token,
        }))
    }

    async fn list_security_principals(
        &self,
        request: Request<v1::ListSecurityPrincipalsRequest>,
    ) -> Result<Response<v1::ListSecurityPrincipalsResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::PrincipalManage,
            PolicyScope::Cluster,
        )
        .await?;
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let request = request.into_inner();
        let size = page_size(request.page_size)?;
        let mut principals = catalog
            .list_security_principals()
            .await
            .map_err(|_| Status::unavailable("management security policy is unavailable"))?;
        principals.sort_by_key(|principal| principal.id);
        let (principals, next_page_token) = page(principals, size, &request.page_token)?;
        let principals = principals
            .into_iter()
            .map(security_principal_response)
            .collect::<Result<_, Status>>()?;
        Ok(Response::new(v1::ListSecurityPrincipalsResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principals,
            next_page_token,
        }))
    }

    async fn create_service_principal(
        &self,
        request: Request<v1::CreateServicePrincipalRequest>,
    ) -> Result<Response<v1::CreateServicePrincipalResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let body = request.get_ref();
        let operation_id = uuid::Uuid::parse_str(&body.idempotency_key)
            .map(|value| value.to_string())
            .ok()
            .filter(|value| value == &body.idempotency_key)
            .ok_or_else(|| Status::invalid_argument("idempotency_key must be a canonical UUID"))?;
        if body.principal_id == 0 || body.expected_grantor_revision == 0 {
            return Err(Status::invalid_argument(
                "principal and reviewed grantor revision must be nonzero",
            ));
        }
        self.authorize(&request, SecurityAction::GrantManage, PolicyScope::Cluster)
            .await?;
        let peer = request
            .extensions()
            .get::<ManagementConnectionInfo>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("management mTLS identity is required"))?;
        let scoped_grants = body
            .scoped_grants
            .iter()
            .map(|grant| {
                Ok(ScopedActionGrant {
                    action: serde_json::from_value(serde_json::Value::String(grant.action.clone()))
                        .map_err(|_| Status::invalid_argument("scoped grant action is invalid"))?,
                    scope: serde_json::from_str(&grant.scope_json)
                        .map_err(|_| Status::invalid_argument("scoped grant scope is invalid"))?,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let principal = SecurityPrincipal {
            format_version: rockstream_types::authorization::SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(body.principal_id),
            display_name: body.display_name.clone(),
            enabled: true,
            revision: 1,
            login_methods: vec![rockstream_types::authorization::LoginMethod::Service {
                service_id: body.service_id.clone(),
            }],
            preset_grants: Vec::new(),
            scoped_grants,
        };
        principal
            .validate()
            .map_err(|_| Status::invalid_argument("service principal is invalid"))?;
        let change = SecurityPrincipalCreateDigest {
            deployment_id: self.deployment_fingerprint(),
            principal,
            grantor_id: peer.principal_id.0,
            grantor_revision: body.expected_grantor_revision,
            certificate_sha256: hex::encode(peer.certificate_sha256),
        };
        let fingerprint = security_principal_create_fingerprint(&change)?;
        self.ensure_service_principal_create_started(
            &request,
            &operation_id,
            &change,
            &fingerprint,
        )
        .await?;
        if let Err(status) = self
            .apply_service_principal_create(&operation_id, &change)
            .await
        {
            if !matches!(
                status.code(),
                tonic::Code::Unavailable | tonic::Code::DataLoss
            ) {
                self.append_service_principal_create_failure(&request, &operation_id, &change)
                    .await?;
            }
            return Err(status);
        }
        Ok(Response::new(v1::CreateServicePrincipalResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal: Some(security_principal_response(change.principal)?),
        }))
    }

    async fn delete_security_principal(
        &self,
        request: Request<v1::DeleteSecurityPrincipalRequest>,
    ) -> Result<Response<v1::DeleteSecurityPrincipalResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let body = request.get_ref();
        let operation_id = uuid::Uuid::parse_str(&body.idempotency_key)
            .map(|value| value.to_string())
            .ok()
            .filter(|value| value == &body.idempotency_key)
            .ok_or_else(|| Status::invalid_argument("idempotency_key must be a canonical UUID"))?;
        if body.principal_id == 0
            || body.expected_revision == 0
            || body.expected_grantor_revision == 0
        {
            return Err(Status::invalid_argument(
                "principal and reviewed policy revisions must be nonzero",
            ));
        }
        self.authorize(&request, SecurityAction::GrantManage, PolicyScope::Cluster)
            .await?;
        let peer = request
            .extensions()
            .get::<ManagementConnectionInfo>()
            .ok_or_else(|| Status::unauthenticated("management mTLS identity is required"))?;
        let change = SecurityPrincipalDeleteDigest {
            deployment_id: self.deployment_fingerprint(),
            principal_id: body.principal_id,
            expected_revision: body.expected_revision,
            grantor_id: peer.principal_id.0,
            grantor_revision: body.expected_grantor_revision,
            certificate_sha256: hex::encode(peer.certificate_sha256),
        };
        let fingerprint = security_principal_delete_fingerprint(&change)?;
        self.ensure_security_principal_delete_started(
            &request,
            &operation_id,
            &change,
            &fingerprint,
        )
        .await?;
        let catalog_operation_id = match self
            .apply_security_principal_delete(&operation_id, &change)
            .await
        {
            Ok(operation_id) => operation_id,
            Err(status) => {
                if !matches!(
                    status.code(),
                    tonic::Code::Unavailable | tonic::Code::DataLoss
                ) {
                    self.append_security_principal_delete_failure(&request, &operation_id, &change)
                        .await?;
                }
                return Err(status);
            }
        };
        Ok(Response::new(v1::DeleteSecurityPrincipalResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: body.principal_id,
            deleted_revision: body.expected_revision + 1,
            operation_id: catalog_operation_id.to_string(),
        }))
    }

    async fn set_security_principal_grants(
        &self,
        request: Request<v1::SetSecurityPrincipalGrantsRequest>,
    ) -> Result<Response<v1::SetSecurityPrincipalGrantsResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let body = request.get_ref();
        let operation_id = uuid::Uuid::parse_str(&body.idempotency_key)
            .map(|value| value.to_string())
            .ok()
            .filter(|value| value == &body.idempotency_key)
            .ok_or_else(|| Status::invalid_argument("idempotency_key must be a canonical UUID"))?;
        if body.principal_id == 0
            || body.expected_revision == 0
            || body.expected_grantor_revision == 0
        {
            return Err(Status::invalid_argument(
                "principal and reviewed policy revisions must be nonzero",
            ));
        }
        self.authorize(&request, SecurityAction::GrantManage, PolicyScope::Cluster)
            .await?;
        let peer = request
            .extensions()
            .get::<ManagementConnectionInfo>()
            .ok_or_else(|| Status::unauthenticated("management mTLS identity is required"))?;
        let preset_grants = body
            .preset_grants
            .iter()
            .map(|grant| {
                Ok(ScopedPresetGrant {
                    preset: serde_json::from_value(serde_json::Value::String(grant.preset.clone()))
                        .map_err(|_| Status::invalid_argument("preset grant is invalid"))?,
                    scope: serde_json::from_str(&grant.scope_json)
                        .map_err(|_| Status::invalid_argument("preset grant scope is invalid"))?,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let scoped_grants = body
            .scoped_grants
            .iter()
            .map(|grant| {
                Ok(ScopedActionGrant {
                    action: serde_json::from_value(serde_json::Value::String(grant.action.clone()))
                        .map_err(|_| Status::invalid_argument("scoped grant action is invalid"))?,
                    scope: serde_json::from_str(&grant.scope_json)
                        .map_err(|_| Status::invalid_argument("scoped grant scope is invalid"))?,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let change = SecurityPrincipalGrantChange {
            deployment_id: self.deployment_fingerprint(),
            principal_id: body.principal_id,
            expected_revision: body.expected_revision,
            grantor_id: peer.principal_id.0,
            grantor_revision: body.expected_grantor_revision,
            certificate_sha256: hex::encode(peer.certificate_sha256),
            preset_grants,
            scoped_grants,
        };
        let accepted = self
            .operations
            .accept_idempotent(
                &operation_id,
                body.protocol_version as u16,
                &change,
                operation_id.clone(),
                crate::management_store::OperationKind::SecurityPrincipalGrants,
                Utc::now().timestamp_millis(),
            )
            .await
            .map_err(store_error)?;
        let accepted = if matches!(
            accepted.status(),
            OperationStatus::Pending | OperationStatus::Waiting
        ) {
            self.process_security_principal_grants(&accepted)
                .await
                .map_err(|_| {
                    Status::unavailable("security grant operation could not be reconciled")
                })?
        } else {
            accepted
        };
        Ok(Response::new(v1::SetSecurityPrincipalGrantsResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            operation: Some(Self::operation(accepted, true)),
        }))
    }

    async fn get_node(
        &self,
        request: Request<v1::GetNodeRequest>,
    ) -> Result<Response<v1::GetNodeResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let worker_id = request
            .get_ref()
            .node_id
            .parse::<u64>()
            .map_err(|_| Status::invalid_argument("node_id must be an unsigned integer"))?;
        self.authorize(
            &request,
            SecurityAction::ClusterObserve,
            PolicyScope::Node {
                node_id: worker_id.to_string(),
            },
        )
        .await?;
        let (source, source_version) = self.nodes();
        let worker = source
            .into_iter()
            .find(|worker| worker.worker_id == WorkerId(worker_id))
            .ok_or_else(|| Status::not_found(format!("node {worker_id} not found")))?;
        Ok(Response::new(v1::GetNodeResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: source_version.clone(),
            node: Some(Self::node(worker, source_version)),
        }))
    }

    async fn list_shards(
        &self,
        request: Request<v1::ListShardsRequest>,
    ) -> Result<Response<v1::ListShardsResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::ClusterObserve,
            PolicyScope::Cluster,
        )
        .await?;
        let request = request.into_inner();
        let size = page_size(request.page_size)?;
        let snapshot = self.shard_manager.snapshot();
        let source_version = format!("lease:{}:{}", snapshot.leader_epoch, snapshot.next_token);
        let mut shards = self
            .shard_manager
            .leases()
            .into_iter()
            .map(|lease| v1::Shard {
                shard_id: lease.shard_id.0.to_string(),
                owner_node_id: lease.worker_id.0.to_string(),
                state: "leased".to_owned(),
                source_version: source_version.clone(),
                lease_token: lease.lease_token.0,
                key_range: String::new(),
                key_range_known: false,
            })
            .collect::<Vec<_>>();
        shards.sort_by(|left, right| left.shard_id.cmp(&right.shard_id));
        let (shards, next_page_token) = page(shards, size, &request.page_token)?;
        Ok(Response::new(v1::ListShardsResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version,
            shards,
            next_page_token,
        }))
    }

    async fn get_shard(
        &self,
        request: Request<v1::GetShardRequest>,
    ) -> Result<Response<v1::GetShardResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let shard_id = request
            .get_ref()
            .shard_id
            .parse::<u64>()
            .map_err(|_| Status::invalid_argument("shard_id must be an unsigned integer"))?;
        self.authorize(
            &request,
            SecurityAction::ClusterObserve,
            PolicyScope::Shard {
                shard_id: shard_id.to_string(),
            },
        )
        .await?;
        let lease = self
            .shard_manager
            .get(ShardId(shard_id))
            .ok_or_else(|| Status::not_found(format!("shard {shard_id} not found")))?;
        let snapshot = self.shard_manager.snapshot();
        Ok(Response::new(v1::GetShardResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: format!("lease:{}:{}", snapshot.leader_epoch, snapshot.next_token),
            shard: Some(v1::Shard {
                shard_id: lease.shard_id.0.to_string(),
                owner_node_id: lease.worker_id.0.to_string(),
                state: "leased".to_owned(),
                source_version: format!("lease:{}:{}", snapshot.leader_epoch, snapshot.next_token),
                lease_token: lease.lease_token.0,
                key_range: String::new(),
                key_range_known: false,
            }),
        }))
    }

    async fn list_security_audit_records(
        &self,
        request: Request<v1::ListSecurityAuditRecordsRequest>,
    ) -> Result<Response<v1::ListSecurityAuditRecordsResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let from_timestamp_ms = request.get_ref().from_timestamp_ms;
        let to_timestamp_ms = request.get_ref().to_timestamp_ms;
        if from_timestamp_ms
            .zip(to_timestamp_ms)
            .is_some_and(|(from, to)| from > to)
        {
            return Err(Status::invalid_argument(
                "from_timestamp_ms must not exceed to_timestamp_ms",
            ));
        }
        let (principal_id, policy_revision) = self
            .authorize(
                &request,
                SecurityAction::SecurityAuditRead,
                PolicyScope::AuditRange {
                    from_ms: from_timestamp_ms,
                    to_ms: to_timestamp_ms,
                },
            )
            .await?;
        let request = request.into_inner();
        let size = page_size(request.page_size)?;
        let after =
            security_audit_page_cursor(&request.page_token, from_timestamp_ms, to_timestamp_ms)?;
        let catalog = self
            .security_catalog
            .as_ref()
            .ok_or_else(|| Status::unavailable("management security catalog is unavailable"))?;
        let records = catalog
            .list_security_audit_page(
                (principal_id, policy_revision),
                from_timestamp_ms,
                to_timestamp_ms,
                after,
                size + 1,
            )
            .await
            .map_err(|_| Status::unavailable("management security audit history is unavailable"))?;
        let record_count = records.len();
        let mut response = v1::ListSecurityAuditRecordsResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: format!("security-audit-records:v{SECURITY_AUDIT_FORMAT_VERSION}"),
            records_json: Vec::new(),
            next_page_token: String::new(),
        };
        for (index, record) in records.into_iter().take(size).enumerate() {
            let mut json = BoundedJsonBuffer {
                bytes: Vec::new(),
                limit: MAX_MESSAGE_BYTES,
                exceeded: false,
            };
            if serde_json::to_writer(&mut json, &record).is_err() {
                if json.exceeded {
                    if response.records_json.is_empty() {
                        return Err(Status::resource_exhausted(
                            "security audit record exceeds the management response size limit",
                        ));
                    }
                    break;
                }
                return Err(Status::internal(
                    "security audit record could not be encoded",
                ));
            }
            let record_json = String::from_utf8(json.bytes)
                .map_err(|_| Status::internal("security audit record could not be encoded"))?;
            response.records_json.push(record_json);
            let previous_page_token = std::mem::replace(
                &mut response.next_page_token,
                if index + 1 < record_count {
                    security_audit_page_token(&record, from_timestamp_ms, to_timestamp_ms)?
                } else {
                    String::new()
                },
            );
            if response.encoded_len() > MAX_MESSAGE_BYTES {
                response.records_json.pop();
                response.next_page_token = previous_page_token;
                if response.records_json.is_empty() {
                    return Err(Status::resource_exhausted(
                        "security audit record exceeds the management response size limit",
                    ));
                }
                break;
            }
        }
        Ok(Response::new(response))
    }

    async fn list_operations(
        &self,
        request: Request<v1::ListOperationsRequest>,
    ) -> Result<Response<v1::ListOperationsResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::OperationHistoryRead,
            PolicyScope::Cluster,
        )
        .await?;
        let size = page_size(request.get_ref().page_size)?;
        let (items, next_page_token) = self
            .operations
            .list(size, &request.get_ref().page_token)
            .await
            .map_err(store_error)?;
        let deployment_id = self.deployment_fingerprint();
        let items = items
            .into_iter()
            .filter(|record| {
                !matches!(
                    record.kind(),
                    crate::management_store::OperationKind::SecurityPrincipalGrants
                        | crate::management_store::OperationKind::SecretRotation
                ) || record
                    .request()
                    .and_then(|request| request.get("deployment_id"))
                    .and_then(serde_json::Value::as_str)
                    == Some(deployment_id.as_str())
            })
            .collect::<Vec<_>>();
        let mut reconciled = Vec::with_capacity(items.len());
        for item in items {
            reconciled.push(self.flush_operation_audit(item).await.map_err(|_| {
                required_audit_unavailable(&request, "management operation audit is unavailable")
            })?);
        }
        Ok(Response::new(v1::ListOperationsResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: "management-operation-records:v1".to_owned(),
            operations: reconciled
                .into_iter()
                .map(|item| Self::operation(item, false))
                .collect(),
            next_page_token,
        }))
    }

    async fn get_operation(
        &self,
        request: Request<v1::GetOperationRequest>,
    ) -> Result<Response<v1::GetOperationResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let record = self
            .operations
            .get(&request.get_ref().operation_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                Status::not_found(format!(
                    "operation {} not found",
                    request.get_ref().operation_id
                ))
            })?;
        if record.kind() == crate::management_store::OperationKind::SecurityPrincipalGrants {
            let change: SecurityPrincipalGrantChange = record
                .request()
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok())
                .ok_or_else(|| Status::not_found("operation was not found"))?;
            if change.deployment_id != self.deployment_fingerprint() {
                return Err(Status::not_found("operation was not found"));
            }
            let caller = self.current_principal(&request).await?;
            if caller.id.0 != change.grantor_id {
                self.authorize(&request, SecurityAction::GrantManage, PolicyScope::Cluster)
                    .await?;
            }
        } else if record.kind() == crate::management_store::OperationKind::SecretRotation {
            let rotation: crate::management_store::SecretRotationOperationRequest = record
                .request()
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok())
                .ok_or_else(|| Status::not_found("operation was not found"))?;
            if rotation.deployment_id != self.deployment_fingerprint() {
                return Err(Status::not_found("operation was not found"));
            }
            let caller = self.current_principal(&request).await?;
            if Some(caller.id.0) != rotation.actor_id {
                self.authorize(
                    &request,
                    SecurityAction::OperationHistoryRead,
                    PolicyScope::Operation {
                        operation_id: request.get_ref().operation_id.clone(),
                    },
                )
                .await?;
            }
        } else {
            self.authorize(
                &request,
                SecurityAction::OperationHistoryRead,
                PolicyScope::Operation {
                    operation_id: request.get_ref().operation_id.clone(),
                },
            )
            .await?;
        }
        let record = self.flush_operation_audit(record).await.map_err(|_| {
            required_audit_unavailable(&request, "management operation audit is unavailable")
        })?;
        Ok(Response::new(v1::GetOperationResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: "management-operation-records:v1".to_owned(),
            operation: Some(Self::operation(record, true)),
        }))
    }

    async fn get_config_summary(
        &self,
        request: Request<v1::GetConfigSummaryRequest>,
    ) -> Result<Response<v1::GetConfigSummaryResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::DiagnosticsRead,
            PolicyScope::Cluster,
        )
        .await?;
        let redacted = toml::Value::try_from(self.config.as_ref()).map_err(|error| {
            Status::internal(format!("effective config serialization failed: {error}"))
        })?;
        let mut values = Vec::new();
        flatten_config("", &redacted, &mut values);
        Ok(Response::new(v1::GetConfigSummaryResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: "effective-node-config:v0.62".to_owned(),
            values,
        }))
    }

    async fn get_capabilities(
        &self,
        request: Request<v1::GetCapabilitiesRequest>,
    ) -> Result<Response<v1::GetCapabilitiesResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::ClusterObserve,
            PolicyScope::Cluster,
        )
        .await?;
        let mut capabilities = vec![
            "GetClusterStatus".to_owned(),
            "ListNodes".to_owned(),
            "GetNode".to_owned(),
            "ListShards".to_owned(),
            "GetShard".to_owned(),
            "ListOperations".to_owned(),
            "ListSecurityPrincipals".to_owned(),
            "CreateServicePrincipal".to_owned(),
            "DeleteSecurityPrincipal".to_owned(),
            "SetSecurityPrincipalGrants".to_owned(),
            "GetOperation".to_owned(),
            "GetConfigSummary".to_owned(),
            "GetCapabilities".to_owned(),
            "GetHealth".to_owned(),
        ];
        if self.drain_runtime.is_some() {
            capabilities.push("DrainWorker".to_owned());
            capabilities.push("CancelOperation".to_owned());
        }
        if self.migration_runtime.is_some() {
            capabilities.push("MigrateShard".to_owned());
        }
        if self.backup_runtime.is_some() {
            capabilities.push("CreateBackup".to_owned());
        }
        capabilities.push("GenerateSupportArtifact".to_owned());
        capabilities.push("DownloadSupportArtifact".to_owned());
        Ok(Response::new(v1::GetCapabilitiesResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: "management-service:v1".to_owned(),
            capabilities,
        }))
    }

    async fn get_health(
        &self,
        request: Request<v1::GetHealthRequest>,
    ) -> Result<Response<v1::GetHealthResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        self.authorize(
            &request,
            SecurityAction::DiagnosticsRead,
            PolicyScope::Cluster,
        )
        .await?;
        Ok(Response::new(v1::GetHealthResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            source_version: format!("topology:{}", self.catalog.version()),
            state: "unknown".to_owned(),
            reason: "authoritative process health telemetry is not registered".to_owned(),
        }))
    }

    async fn drain_worker(
        &self,
        request: Request<v1::DrainWorkerRequest>,
    ) -> Result<Response<v1::DrainWorkerResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let worker_id = request
            .get_ref()
            .worker_id
            .parse::<u64>()
            .map_err(|_| Status::invalid_argument("worker_id must be an unsigned integer"))?;
        self.authorize(
            &request,
            SecurityAction::NodeDrain,
            PolicyScope::Node {
                node_id: worker_id.to_string(),
            },
        )
        .await?;
        let request = request.into_inner();
        let runtime = self
            .drain_runtime
            .as_ref()
            .ok_or_else(|| Status::unavailable("DrainWorker executor is not attached"))?;
        let accepted = self
            .operations
            .accept_idempotent(
                &request.idempotency_key,
                request.protocol_version as u16,
                &DrainWorkerDigest { worker_id },
                request.idempotency_key.clone(),
                crate::management_store::OperationKind::DrainWorker,
                Utc::now().timestamp_millis(),
            )
            .await
            .map_err(store_error)?;
        if matches!(
            accepted.status(),
            crate::management_store::OperationStatus::Pending
                | crate::management_store::OperationStatus::Waiting
        ) {
            runtime
                .schedule(WorkerId(worker_id), accepted.operation_id().to_owned())
                .await;
        }
        Ok(Response::new(v1::DrainWorkerResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            operation: Some(Self::operation(accepted, false)),
        }))
    }

    async fn migrate_shard(
        &self,
        request: Request<v1::MigrateShardRequest>,
    ) -> Result<Response<v1::MigrateShardResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let shard_id = request
            .get_ref()
            .shard_id
            .parse::<u64>()
            .map_err(|_| Status::invalid_argument("shard_id must be an unsigned integer"))?;
        self.authorize(
            &request,
            SecurityAction::ShardMigrate,
            PolicyScope::Shard {
                shard_id: shard_id.to_string(),
            },
        )
        .await?;
        let request = request.into_inner();
        let target_node_id = request
            .target_node_id
            .parse::<u64>()
            .map_err(|_| Status::invalid_argument("target_node_id must be an unsigned integer"))?;
        if self.shard_manager.get(ShardId(shard_id)).is_none() {
            return Err(Status::not_found(format!("shard {shard_id} not found")));
        }
        if self.catalog.get(WorkerId(target_node_id)).is_none() {
            return Err(Status::not_found(format!(
                "node {target_node_id} not found"
            )));
        }
        let runtime = self
            .migration_runtime
            .as_ref()
            .ok_or_else(|| Status::unavailable("MigrateShard executor is not attached"))?;
        let accepted = self
            .operations
            .accept_idempotent(
                &request.idempotency_key,
                request.protocol_version as u16,
                &MigrateShardDigest {
                    shard_id,
                    target_node_id,
                },
                request.idempotency_key.clone(),
                crate::management_store::OperationKind::MigrateShard,
                Utc::now().timestamp_millis(),
            )
            .await
            .map_err(store_error)?;
        if matches!(
            accepted.status(),
            crate::management_store::OperationStatus::Pending
                | crate::management_store::OperationStatus::Waiting
        ) {
            runtime
                .schedule(
                    ShardId(shard_id),
                    WorkerId(target_node_id),
                    accepted.operation_id().to_owned(),
                )
                .await;
        }
        Ok(Response::new(v1::MigrateShardResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            operation: Some(Self::operation(accepted, false)),
        }))
    }

    async fn create_backup(
        &self,
        request: Request<v1::CreateBackupRequest>,
    ) -> Result<Response<v1::CreateBackupResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let destination = request.get_ref().destination.trim().to_owned();
        if destination.is_empty()
            || destination.chars().any(char::is_control)
            || destination
                .split_once("://")
                .is_some_and(|(scheme, _)| !matches!(scheme, "file" | "s3"))
            || destination
                .strip_prefix("s3://")
                .is_some_and(|rest| rest.split('/').next().unwrap_or_default().is_empty())
            || destination == "file://"
        {
            return Err(Status::invalid_argument(
                "destination must be a local path, file:// path, or s3://bucket/prefix",
            ));
        }
        self.authorize(
            &request,
            SecurityAction::BackupCreate,
            PolicyScope::BackupDestination {
                destination: destination.clone(),
            },
        )
        .await?;
        let request = request.into_inner();
        let runtime = self
            .backup_runtime
            .as_ref()
            .ok_or_else(|| Status::unavailable("CreateBackup executor is not attached"))?;
        let accepted = self
            .operations
            .accept_idempotent(
                &request.idempotency_key,
                request.protocol_version as u16,
                &CreateBackupDigest {
                    destination: destination.clone(),
                },
                request.idempotency_key.clone(),
                crate::management_store::OperationKind::CreateBackup,
                Utc::now().timestamp_millis(),
            )
            .await
            .map_err(store_error)?;
        if matches!(
            accepted.status(),
            OperationStatus::Pending | OperationStatus::Waiting
        ) {
            runtime.schedule(accepted.operation_id().to_owned()).await;
        }
        Ok(Response::new(v1::CreateBackupResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            operation: Some(Self::operation(accepted, false)),
        }))
    }

    async fn cancel_operation(
        &self,
        request: Request<v1::CancelOperationRequest>,
    ) -> Result<Response<v1::CancelOperationResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let operation_id = request.get_ref().operation_id.clone();
        let operation_scope = PolicyScope::Operation {
            operation_id: operation_id.clone(),
        };
        let (principal_id, policy_revision) = self
            .authorize(
                &request,
                SecurityAction::OperationCancel,
                operation_scope.clone(),
            )
            .await?;
        let security_catalog = self.security_catalog.as_ref().ok_or_else(|| {
            required_audit_unavailable(&request, "management security catalog is unavailable")
        })?;
        let record = self
            .operations
            .get(&operation_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| Status::not_found(format!("operation {operation_id} not found")))?;
        let scope = serde_json::to_string(&operation_scope)
            .map_err(|_| Status::internal("management operation scope serialization failed"))?;
        let cancellation_denial = |record: &crate::management_store::OperationRecord| {
            let status = format!("{:?}", record.status()).to_lowercase();
            let state = format!("{status}:{}", record.phase().unwrap_or("not_applicable"));
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!(
                    "management-operation-cancel-denied:{}",
                    uuid::Uuid::new_v4()
                ),
                timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
                actor: AuditIdentity::Verified(format!("principal:{}", principal_id.0)),
                target: AuditField::Known(format!("operation:{operation_id}")),
                scope: AuditField::Known(scope.clone()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Failure,
                correlation: AuditCorrelation::Observed(operation_id.clone()),
                operation_id: AuditField::Known(operation_id.clone()),
                policy_revision: AuditField::Known(policy_revision),
                before_state: AuditField::Known(state.clone()),
                after_state: AuditField::Known(state),
            }
        };
        let safe = record.status() == OperationStatus::Pending
            || (matches!(
                record.status(),
                OperationStatus::Running | OperationStatus::Waiting
            ) && matches!(
                record.phase(),
                Some(
                    "validating_worker_and_shard_ownership"
                        | "validating_lease_and_workers"
                        | "donor_handoff_started"
                        | "donor_flushed_and_closed"
                )
            ));
        if !safe {
            append_security_audit(security_catalog.as_ref(), cancellation_denial(&record))
                .await
                .map_err(|_| {
                    required_audit_unavailable(
                        &request,
                        "management operation audit is unavailable",
                    )
                })?;
            return Err(Status::failed_precondition(
                "operation cancellation is past its safe boundary",
            ));
        }
        let status = record.status();
        let phase = if status == OperationStatus::Pending {
            "cancelled_before_start"
        } else {
            "cancelled_before_lease_transfer"
        };
        let cancelled_at_ms = Utc::now().timestamp_millis().max(1);
        let audit = SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: format!("management-operation-cancel:{operation_id}"),
            timestamp_ms: cancelled_at_ms as u64,
            actor: AuditIdentity::Verified(format!("principal:{}", principal_id.0)),
            target: AuditField::Known(format!("operation:{operation_id}")),
            scope: AuditField::Known(scope.clone()),
            action: SecurityAuditClass::AdminOperationCompletion,
            outcome: SecurityAuditOutcome::Success,
            correlation: AuditCorrelation::Observed(operation_id.clone()),
            operation_id: AuditField::Known(operation_id.clone()),
            policy_revision: AuditField::Known(policy_revision),
            before_state: AuditField::Known(format!("{:?}", status).to_lowercase()),
            after_state: AuditField::Known(phase.to_owned()),
        };
        let record = match self
            .operations
            .transition_if_with_audit(
                record.operation_id(),
                status,
                record.phase(),
                crate::management_store::OperationUpdate {
                    status: OperationStatus::Cancelled,
                    updated_at_ms: cancelled_at_ms,
                    progress: record.progress(),
                    phase: Some(phase.to_owned()),
                    error_code: None,
                    next_steps: Vec::new(),
                },
                audit,
            )
            .await
        {
            Ok(record) => record,
            Err(crate::management_store::OperationStoreError::TransitionConflict(_)) => {
                let current = self
                    .operations
                    .get(&operation_id)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| {
                        Status::not_found(format!("operation {operation_id} not found"))
                    })?;
                append_security_audit(security_catalog.as_ref(), cancellation_denial(&current))
                    .await
                    .map_err(|_| {
                        required_audit_unavailable(
                            &request,
                            "management operation audit is unavailable",
                        )
                    })?;
                return Err(Status::failed_precondition(
                    "operation cancellation is past its safe boundary",
                ));
            }
            Err(error) => return Err(store_error(error)),
        };
        let record = self.flush_operation_audit(record).await.map_err(|_| {
            required_audit_unavailable(&request, "management operation audit is unavailable")
        })?;
        Ok(Response::new(v1::CancelOperationResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            operation: Some(Self::operation(record, false)),
        }))
    }

    async fn generate_support_artifact(
        &self,
        request: Request<v1::GenerateSupportArtifactRequest>,
    ) -> Result<Response<v1::GenerateSupportArtifactResponse>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let key = request.get_ref().idempotency_key.clone();
        if uuid::Uuid::parse_str(&key)
            .map(|value| value.to_string())
            .ok()
            .as_deref()
            != Some(key.as_str())
        {
            return Err(Status::invalid_argument(
                "idempotency_key must be a canonical UUID",
            ));
        }
        let node_id = if request.get_ref().node_id.is_empty() {
            None
        } else {
            let value = request
                .get_ref()
                .node_id
                .parse::<u64>()
                .map_err(|_| Status::invalid_argument("node_id must be an unsigned integer"))?;
            if value.to_string() != request.get_ref().node_id {
                return Err(Status::invalid_argument(
                    "node_id must use canonical decimal form",
                ));
            }
            Some(value)
        };
        let scope = match node_id {
            Some(node_id) => PolicyScope::Node {
                node_id: node_id.to_string(),
            },
            None => PolicyScope::Cluster,
        };
        let scope_label = node_id.map_or_else(|| "cluster".to_owned(), |id| format!("node:{id}"));
        let (principal_id, policy_revision) = self
            .authorize(&request, SecurityAction::SupportGenerate, scope.clone())
            .await?;
        let _generation_permit = self
            .support_generation_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("support artifact generation is busy"))?;
        let mut accepted = self
            .operations
            .accept_idempotent(
                &key,
                request.get_ref().protocol_version as u16,
                &SupportArtifactDigest {
                    principal_id: principal_id.0,
                    node_id,
                },
                key.clone(),
                crate::management_store::OperationKind::GenerateSupportArtifact,
                Utc::now().timestamp_millis().max(1),
            )
            .await
            .map_err(store_error)?;
        crate::support_artifact::maybe_crash_after_debug_test_boundary("operation-accepted");
        accepted = self.flush_operation_audit(accepted).await.map_err(|_| {
            required_audit_unavailable(&request, "support artifact audit is unavailable")
        })?;
        let expires_at_ms = accepted
            .started_at_ms()
            .checked_add(ARTIFACT_TTL.as_millis() as i64)
            .filter(|value| *value > 0)
            .ok_or_else(|| Status::internal("support artifact expiry overflow"))?
            as u64;
        loop {
            if matches!(
                accepted.status(),
                OperationStatus::Running
                    | OperationStatus::Succeeded
                    | OperationStatus::Failed
                    | OperationStatus::Cancelled
            ) || Utc::now().timestamp_millis().max(1) as u64 >= expires_at_ms
            {
                break;
            }
            match self
                .operations
                .transition_if(
                    accepted.operation_id(),
                    accepted.status(),
                    accepted.phase(),
                    crate::management_store::OperationUpdate {
                        status: OperationStatus::Running,
                        updated_at_ms: Utc::now().timestamp_millis().max(1),
                        progress: Some(0),
                        phase: Some("generating_support_artifact".to_owned()),
                        error_code: None,
                        next_steps: Vec::new(),
                    },
                )
                .await
            {
                Ok(running) => {
                    accepted = running;
                    break;
                }
                Err(crate::management_store::OperationStoreError::TransitionConflict(_)) => {
                    accepted = self
                        .operations
                        .get(&key)
                        .await
                        .map_err(store_error)?
                        .ok_or_else(|| Status::not_found(format!("operation {key} not found")))?;
                }
                Err(error) => return Err(store_error(error)),
            }
        }
        if accepted.status() == OperationStatus::Succeeded {
            let available = self
                .support_artifacts
                .metadata(&key, Utc::now().timestamp_millis().max(1) as u64)
                .await
                .is_ok_and(|metadata| {
                    metadata.owner == principal_id
                        && metadata.scope == scope
                        && metadata.expires_at_ms == expires_at_ms
                });
            if !available {
                self.record_support_artifact_audit(
                    &request,
                    principal_id,
                    policy_revision,
                    SupportArtifactAudit::operation(
                        &key,
                        &scope,
                        SecurityAuditClass::AdminOperationCompletion,
                        SecurityAuditOutcome::Failure,
                        AuditField::Known("available".to_owned()),
                        AuditField::Known("unavailable".to_owned()),
                    ),
                )
                .await?;
                return Err(Status::failed_precondition(
                    "support artifact expired or was cleared; use a new idempotency key",
                ));
            }
            return Ok(Response::new(v1::GenerateSupportArtifactResponse {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                opaque_id: key,
                expires_at_ms,
            }));
        }
        if matches!(
            accepted.status(),
            OperationStatus::Failed | OperationStatus::Cancelled
        ) {
            return Err(Status::failed_precondition(
                "support artifact operation is already terminal",
            ));
        }
        if Utc::now().timestamp_millis().max(1) as u64 >= expires_at_ms {
            self.fail_support_artifact_generation(
                &request,
                principal_id,
                policy_revision,
                (&key, &scope),
                &accepted,
                "expired_before_generation",
            )
            .await?;
            return Err(Status::deadline_exceeded(
                "support artifact operation expired before generation",
            ));
        }
        let running = accepted;
        crate::support_artifact::maybe_crash_after_debug_test_boundary("operation-running");
        self.record_support_artifact_audit(
            &request,
            principal_id,
            policy_revision,
            SupportArtifactAudit::operation(
                &key,
                &scope,
                SecurityAuditClass::AdminOperationStart,
                SecurityAuditOutcome::Success,
                AuditField::Known("pending".to_owned()),
                AuditField::Known("generating".to_owned()),
            ),
        )
        .await?;
        crate::support_artifact::maybe_crash_after_debug_test_boundary("start-audit");
        let now_ms = Utc::now().timestamp_millis().max(1) as u64;
        let existing = self.support_artifacts.metadata(&key, now_ms).await;
        match existing {
            Ok(metadata)
                if metadata.owner == principal_id
                    && metadata.scope == scope
                    && metadata.expires_at_ms == expires_at_ms => {}
            Ok(_) => {
                return Err(Status::permission_denied(
                    "support artifact identity is bound to another actor or scope",
                ));
            }
            Err(ArtifactStoreError::NotFound) => {
                let generated_at_ms = running.started_at_ms().max(1) as u64;
                let content = match self
                    .support_artifact_content(node_id, scope_label, generated_at_ms)
                    .await
                {
                    Ok(content) => content,
                    Err(status) => {
                        self.fail_support_artifact_generation(
                            &request,
                            principal_id,
                            policy_revision,
                            (&key, &scope),
                            &running,
                            "generation_failed",
                        )
                        .await?;
                        return Err(status);
                    }
                };
                if let Err(error) = self
                    .support_artifacts
                    .insert(
                        key.clone(),
                        principal_id,
                        scope.clone(),
                        Arc::from(content),
                        ArtifactExpiry {
                            unix_ms: expires_at_ms,
                        },
                        Utc::now().timestamp_millis().max(1) as u64,
                    )
                    .await
                {
                    let status = match error {
                        ArtifactStoreError::TooLarge | ArtifactStoreError::StorageFull => {
                            Status::resource_exhausted("support artifact storage budget is full")
                        }
                        ArtifactStoreError::Exists => {
                            Status::already_exists("support artifact identity already exists")
                        }
                        ArtifactStoreError::NotFound | ArtifactStoreError::WrongOwner => {
                            Status::internal("support artifact store rejected the new artifact")
                        }
                        ArtifactStoreError::StorageUnavailable => {
                            Status::unavailable("support artifact storage is unavailable")
                        }
                        ArtifactStoreError::Unsupported => Status::unavailable(
                            "support artifact storage requires atomic conditional writes",
                        ),
                    };
                    self.fail_support_artifact_generation(
                        &request,
                        principal_id,
                        policy_revision,
                        (&key, &scope),
                        &running,
                        "generation_failed",
                    )
                    .await?;
                    return Err(status);
                }
            }
            Err(error) => {
                self.fail_support_artifact_generation(
                    &request,
                    principal_id,
                    policy_revision,
                    (&key, &scope),
                    &running,
                    "storage_unavailable",
                )
                .await?;
                return Err(match error {
                    ArtifactStoreError::Unsupported => Status::unavailable(
                        "support artifact storage requires atomic conditional writes",
                    ),
                    _ => Status::unavailable("support artifact storage is unavailable"),
                });
            }
        }
        let completion_phase = format!("available_until_ms:{expires_at_ms}");
        let audit = SupportArtifactAudit::operation(
            &key,
            &scope,
            SecurityAuditClass::AdminOperationCompletion,
            SecurityAuditOutcome::Success,
            AuditField::Known("generating".to_owned()),
            AuditField::Known(completion_phase.clone()),
        )
        .into_record(principal_id, policy_revision)?;
        let completed = match self
            .operations
            .transition_if_with_audit(
                running.operation_id(),
                OperationStatus::Running,
                running.phase(),
                crate::management_store::OperationUpdate {
                    status: OperationStatus::Succeeded,
                    updated_at_ms: Utc::now().timestamp_millis().max(1),
                    progress: Some(100),
                    phase: Some(completion_phase.clone()),
                    error_code: None,
                    next_steps: Vec::new(),
                },
                audit,
            )
            .await
        {
            Ok(completed) => completed,
            Err(error @ crate::management_store::OperationStoreError::TransitionConflict(_)) => {
                let completed = self
                    .operations
                    .get(running.operation_id())
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| {
                        Status::not_found(format!("operation {} not found", running.operation_id()))
                    })?;
                if completed.status() != OperationStatus::Succeeded
                    || completed.phase() != Some(completion_phase.as_str())
                {
                    if matches!(
                        completed.status(),
                        OperationStatus::Failed | OperationStatus::Cancelled
                    ) {
                        self.support_artifacts
                            .remove(running.operation_id(), principal_id)
                            .await
                            .map_err(|_| {
                                Status::unavailable("support artifact cleanup is unavailable")
                            })?;
                    }
                    return Err(store_error(error));
                }
                completed
            }
            Err(error) => return Err(store_error(error)),
        };
        crate::support_artifact::maybe_crash_after_debug_test_boundary("completion-audit");
        self.flush_operation_audit(completed).await.map_err(|_| {
            required_audit_unavailable(&request, "support artifact audit is unavailable")
        })?;
        crate::support_artifact::maybe_crash_after_debug_test_boundary("operation-succeeded");
        Ok(Response::new(v1::GenerateSupportArtifactResponse {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            opaque_id: key,
            expires_at_ms,
        }))
    }

    async fn download_support_artifact(
        &self,
        request: Request<v1::DownloadSupportArtifactRequest>,
    ) -> Result<Response<Self::DownloadSupportArtifactStream>, Status> {
        let _permit = self.acquire_request()?;
        Self::ensure_version(request.get_ref().protocol_version)?;
        let artifact_id = request.get_ref().opaque_id.clone();
        if uuid::Uuid::parse_str(&artifact_id)
            .map(|value| value.to_string())
            .ok()
            .as_deref()
            != Some(artifact_id.as_str())
        {
            return Err(Status::not_found("support artifact not found or expired"));
        }
        let artifact_scope = PolicyScope::Artifact {
            opaque_id: artifact_id.clone(),
        };
        let (principal_id, policy_revision) = self
            .authorize(
                &request,
                SecurityAction::SupportDownload,
                artifact_scope.clone(),
            )
            .await?;
        let metadata = match self
            .support_artifacts
            .metadata(&artifact_id, Utc::now().timestamp_millis().max(1) as u64)
            .await
        {
            Ok(metadata) if metadata.owner == principal_id => metadata,
            Ok(_) | Err(ArtifactStoreError::NotFound) => {
                self.record_support_artifact_audit(
                    &request,
                    principal_id,
                    policy_revision,
                    SupportArtifactAudit::download_denial(&artifact_id, &artifact_scope),
                )
                .await?;
                return Err(Status::not_found("support artifact not found or expired"));
            }
            Err(_) => return Err(Status::unavailable("support artifact store is unavailable")),
        };
        let (downloaded_principal, policy_revision) = self
            .authorize_actions(
                &request,
                &[
                    (SecurityAction::SupportDownload, artifact_scope.clone()),
                    (SecurityAction::SupportGenerate, metadata.scope.clone()),
                ],
            )
            .await?;
        if downloaded_principal != principal_id || metadata.expires_at_ms == 0 {
            return Err(Status::not_found("support artifact not found or expired"));
        }
        let download_permit = self
            .support_download_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("support artifact download limit reached"))?;
        let (content, expires_at_ms, expires_at) = match self
            .support_artifacts
            .download(
                &artifact_id,
                principal_id,
                Utc::now().timestamp_millis().max(1) as u64,
            )
            .await
        {
            Ok((content, expires_at_ms, expires_at)) if expires_at_ms == metadata.expires_at_ms => {
                (content, expires_at_ms, expires_at)
            }
            Ok(_) => return Err(Status::internal("support artifact expiry metadata changed")),
            Err(ArtifactStoreError::WrongOwner | ArtifactStoreError::NotFound) => {
                self.record_support_artifact_audit(
                    &request,
                    principal_id,
                    policy_revision,
                    SupportArtifactAudit::download_denial(&artifact_id, &artifact_scope),
                )
                .await?;
                return Err(Status::not_found("support artifact not found or expired"));
            }
            Err(ArtifactStoreError::TooLarge) => {
                self.record_support_artifact_audit(
                    &request,
                    principal_id,
                    policy_revision,
                    SupportArtifactAudit::download_denial(&artifact_id, &artifact_scope),
                )
                .await?;
                return Err(Status::resource_exhausted(
                    "support artifact exceeds the 10 MiB limit",
                ));
            }
            Err(_) => return Err(Status::unavailable("support artifact store is unavailable")),
        };
        self.record_support_artifact_audit(
            &request,
            principal_id,
            policy_revision,
            SupportArtifactAudit {
                operation_id: AuditField::NotApplicable,
                correlation: AuditCorrelation::Unknown,
                artifact_id: &artifact_id,
                scope: &artifact_scope,
                action: SecurityAuditClass::AdminOperationStart,
                outcome: SecurityAuditOutcome::Success,
                before_state: AuditField::NotApplicable,
                after_state: AuditField::NotApplicable,
            },
        )
        .await?;
        let peer = request
            .extensions()
            .get::<ManagementConnectionInfo>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("management mTLS identity is required"))?;
        let stream_service = self.clone();
        let stream_artifact_scope = artifact_scope.clone();
        let stream_source_scope = metadata.scope.clone();
        let stream = futures::stream::unfold(
            (
                content,
                Some(0usize),
                download_permit,
                expires_at_ms,
                expires_at,
            ),
            move |(content, offset, permit, expires_at_ms, expires_at)| {
                let service = stream_service.clone();
                let peer = peer.clone();
                let artifact_scope = stream_artifact_scope.clone();
                let source_scope = stream_source_scope.clone();
                async move {
                    let offset = offset?;
                    if Instant::now() >= expires_at {
                        return Some((
                            Err(Status::not_found("support artifact not found or expired")),
                            (content, None, permit, expires_at_ms, expires_at),
                        ));
                    }
                    let mut authorization_request = Request::new(());
                    authorization_request.extensions_mut().insert(peer);
                    let authorization = service
                        .authorize_actions(
                            &authorization_request,
                            &[
                                (SecurityAction::SupportDownload, artifact_scope),
                                (SecurityAction::SupportGenerate, source_scope),
                            ],
                        )
                        .await
                        .and_then(|(authorized_principal, _)| {
                            if authorized_principal != principal_id {
                                Err(Status::unauthenticated(
                                    "management identity is no longer enabled",
                                ))
                            } else {
                                Ok(())
                            }
                        });
                    if let Err(status) = authorization {
                        return Some((
                            Err(status),
                            (content, None, permit, expires_at_ms, expires_at),
                        ));
                    }
                    if offset >= content.len() {
                        return None;
                    }
                    let end = offset.saturating_add(64 * 1024).min(content.len());
                    let chunk = v1::DownloadSupportArtifactChunk {
                        content: content[offset..end].to_vec(),
                        offset: offset as u64,
                        final_chunk: end == content.len(),
                        expires_at_ms,
                    };
                    Some((
                        Ok(chunk),
                        (content, Some(end), permit, expires_at_ms, expires_at),
                    ))
                }
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use object_store::memory::InMemory;
    use rockstream_types::authorization::{
        LoginMethod, ScopedPresetGrant, SECURITY_PRINCIPAL_FORMAT_VERSION,
    };
    use rockstream_types::topology::WorkerMessage;

    #[test]
    fn management_admin_requires_mtls_and_admin_grant_on_same_principal() {
        let principal = |id, login_method, preset| SecurityPrincipal {
            format_version: SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(id),
            display_name: format!("principal-{id}"),
            enabled: true,
            revision: 1,
            login_methods: vec![login_method],
            preset_grants: vec![ScopedPresetGrant {
                preset,
                scope: PolicyScope::Cluster,
            }],
            scoped_grants: Vec::new(),
        };
        let split = [
            principal(
                1,
                LoginMethod::Mtls {
                    certificate_sha256: [1; 32],
                },
                PermissionPreset::Operator,
            ),
            principal(
                2,
                LoginMethod::Oidc {
                    issuer: "https://issuer.example".to_owned(),
                    subject: "admin".to_owned(),
                },
                PermissionPreset::Administrator,
            ),
        ];
        let mtls_admin = [principal(
            3,
            LoginMethod::Mtls {
                certificate_sha256: [3; 32],
            },
            PermissionPreset::Administrator,
        )];

        assert!(!has_management_admin(&split));
        assert!(has_management_admin(&mtls_admin));
    }

    #[test]
    fn unavailable_required_audit_closes_authenticated_session() {
        let peer = ManagementConnectionInfo {
            certificate_sha256: [7; 32],
            principal_id: PrincipalId(1),
            closed: Arc::new(AtomicBool::new(false)),
        };
        let mut request = Request::new(());
        request.extensions_mut().insert(peer.clone());

        let status = required_audit_unavailable(&request, "audit unavailable");

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), "audit unavailable");
        assert!(peer.is_closed());
    }

    async fn test_security_catalog() -> Arc<dyn CatalogStore> {
        test_security_catalog_with_store(Arc::new(InMemory::new())).await
    }

    async fn test_security_catalog_with_store(store: Arc<InMemory>) -> Arc<dyn CatalogStore> {
        let catalog = Arc::new(rockstream_storage::catalog::DurableCatalogStore::new(
            store,
            "management-test",
        ));
        let principal = rockstream_types::authorization::SecurityPrincipal {
            format_version: rockstream_types::authorization::SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(1),
            display_name: "management-test-administrator".to_owned(),
            enabled: true,
            revision: 1,
            login_methods: vec![rockstream_types::authorization::LoginMethod::Mtls {
                certificate_sha256: [7; 32],
            }],
            preset_grants: vec![
                rockstream_types::authorization::ScopedPresetGrant {
                    preset: PermissionPreset::Administrator,
                    scope: PolicyScope::Cluster,
                },
                rockstream_types::authorization::ScopedPresetGrant {
                    preset: PermissionPreset::Operator,
                    scope: PolicyScope::Cluster,
                },
            ],
            scoped_grants: Vec::new(),
        };
        let audit = SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: "management-test-bootstrap".to_owned(),
            timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
            actor: AuditIdentity::Unknown,
            target: AuditField::Known("principal:1".to_owned()),
            scope: AuditField::Known("cluster".to_owned()),
            action: SecurityAuditClass::GrantChange,
            outcome: SecurityAuditOutcome::Success,
            correlation: AuditCorrelation::NotApplicable,
            operation_id: AuditField::Known("1".to_owned()),
            policy_revision: AuditField::Known(1),
            before_state: AuditField::NotApplicable,
            after_state: AuditField::Known(format!(
                "revision={};policy={}",
                principal.revision,
                serde_json::to_string(&(
                    principal.enabled,
                    &principal.preset_grants,
                    &principal.scoped_grants
                ))
                .unwrap()
            )),
        };
        catalog
            .commit_txn(
                CatalogTxn::new(
                    1,
                    1,
                    vec![CatalogMutation::PutSecurityPrincipal {
                        principal,
                        expected_revision: None,
                        grantor_revision: None,
                        audit,
                    }],
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let operator = SecurityPrincipal {
            format_version: rockstream_types::authorization::SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(2),
            display_name: "management-test-operator-only".to_owned(),
            enabled: true,
            revision: 1,
            login_methods: vec![rockstream_types::authorization::LoginMethod::Mtls {
                certificate_sha256: [8; 32],
            }],
            preset_grants: vec![rockstream_types::authorization::ScopedPresetGrant {
                preset: PermissionPreset::Operator,
                scope: PolicyScope::Cluster,
            }],
            scoped_grants: Vec::new(),
        };
        let operator_audit = SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: "management-test-operator-grant".to_owned(),
            timestamp_ms: Utc::now().timestamp_millis().max(1) as u64,
            actor: AuditIdentity::Verified("principal:1".to_owned()),
            target: AuditField::Known("principal:2".to_owned()),
            scope: AuditField::Known("cluster".to_owned()),
            action: SecurityAuditClass::GrantChange,
            outcome: SecurityAuditOutcome::Success,
            correlation: AuditCorrelation::NotApplicable,
            operation_id: AuditField::Known("2".to_owned()),
            policy_revision: AuditField::Known(1),
            before_state: AuditField::NotApplicable,
            after_state: AuditField::Known(format!(
                "revision=1;policy={}",
                serde_json::to_string(&(
                    operator.enabled,
                    &operator.preset_grants,
                    &operator.scoped_grants
                ))
                .unwrap()
            )),
        };
        catalog
            .commit_txn(
                CatalogTxn::new(
                    2,
                    2,
                    vec![CatalogMutation::PutSecurityPrincipal {
                        principal: operator,
                        expected_revision: None,
                        grantor_revision: Some((PrincipalId(1), 1)),
                        audit: operator_audit,
                    }],
                )
                .unwrap(),
            )
            .await
            .unwrap();
        catalog
    }

    async fn cluster_status(
        service: &ManagementService,
    ) -> Result<v1::GetClusterStatusResponse, Status> {
        let mut request = Request::new(v1::GetClusterStatusRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
        });
        request.extensions_mut().insert(ManagementConnectionInfo {
            certificate_sha256: [7; 32],
            principal_id: PrincipalId(1),
            closed: Arc::new(AtomicBool::new(false)),
        });
        <ManagementService as v1::management_service_server::ManagementService>::get_cluster_status(
            service, request,
        )
        .await
        .map(Response::into_inner)
    }

    fn authenticated_request<T>(request: T) -> Request<T> {
        let mut request = Request::new(request);
        request.extensions_mut().insert(ManagementConnectionInfo {
            certificate_sha256: [7; 32],
            principal_id: PrincipalId(1),
            closed: Arc::new(AtomicBool::new(false)),
        });
        request
    }

    #[tokio::test]
    async fn pending_support_artifact_cancellation_prevents_generation() {
        let security_catalog = test_security_catalog().await;
        let operations = ManagementOperationStore::new(Arc::new(InMemory::new()));
        let key = uuid::Uuid::new_v4().to_string();
        let accepted_at_ms = Utc::now().timestamp_millis().max(1);
        let accepted = operations
            .accept_idempotent(
                &key,
                rockstream_management_proto::PROTOCOL_VERSION as u16,
                &SupportArtifactDigest {
                    principal_id: 1,
                    node_id: None,
                },
                key.clone(),
                crate::management_store::OperationKind::GenerateSupportArtifact,
                accepted_at_ms,
            )
            .await
            .unwrap();
        assert_eq!(accepted.status(), OperationStatus::Pending);
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations.clone(),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog);

        let cancelled = <ManagementService as v1::management_service_server::ManagementService>::cancel_operation(
            &service,
            authenticated_request(v1::CancelOperationRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                operation_id: key.clone(),
            }),
        )
        .await
        .unwrap()
        .into_inner()
        .operation
        .unwrap();
        let updated_at = cancelled.updated_at.clone();
        assert_eq!(
            cancelled,
            v1::Operation {
                operation_id: key.clone(),
                kind: "generate_support_artifact".to_owned(),
                state: "cancelled".to_owned(),
                started_at: timestamp(accepted.started_at_ms()),
                updated_at,
                progress: String::new(),
                phase: "cancelled_before_start".to_owned(),
                error_code: String::new(),
                next_steps: Vec::new(),
                source_version: format!("operation-record:{}", accepted.record_version()),
                result_json: String::new(),
            }
        );

        let retry = <ManagementService as v1::management_service_server::ManagementService>::generate_support_artifact(
            &service,
            authenticated_request(v1::GenerateSupportArtifactRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                node_id: String::new(),
                idempotency_key: key.clone(),
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(retry.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            retry.message(),
            "support artifact operation is already terminal"
        );
        assert!(matches!(
            service
                .support_artifacts
                .metadata(&key, Utc::now().timestamp_millis().max(1) as u64)
                .await,
            Err(ArtifactStoreError::NotFound)
        ));
        assert_eq!(
            operations.get(&key).await.unwrap().unwrap().status(),
            OperationStatus::Cancelled
        );
    }

    #[tokio::test]
    async fn failed_support_artifact_retry_removes_late_object_write() {
        let security_catalog = test_security_catalog().await;
        let operations = ManagementOperationStore::new(Arc::new(InMemory::new()));
        let mut service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations.clone(),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let started = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        service.support_artifacts.artifact_put_gate =
            Some((Arc::clone(&started), Arc::clone(&resume)));

        let key = uuid::Uuid::new_v4().to_string();
        let generation_service = service.clone();
        let generation_key = key.clone();
        let generation = tokio::spawn(async move {
            <ManagementService as v1::management_service_server::ManagementService>::generate_support_artifact(
                &generation_service,
                authenticated_request(v1::GenerateSupportArtifactRequest {
                    protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                    node_id: String::new(),
                    idempotency_key: generation_key,
                }),
            )
            .await
        });
        started.notified().await;

        let running = operations.get(&key).await.unwrap().unwrap();
        assert_eq!(running.status(), OperationStatus::Running);
        let scope = PolicyScope::Cluster;
        let failure_request = authenticated_request(v1::GenerateSupportArtifactRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            node_id: String::new(),
            idempotency_key: key.clone(),
        });
        let (principal_id, policy_revision) = service
            .authorize(
                &failure_request,
                SecurityAction::SupportGenerate,
                scope.clone(),
            )
            .await
            .unwrap();
        service
            .fail_support_artifact_generation(
                &failure_request,
                principal_id,
                policy_revision,
                (&key, &scope),
                &running,
                "injected_failure",
            )
            .await
            .unwrap();

        resume.notify_one();
        let error = generation.await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            format!("operation {key} changed while the request was processed")
        );
        let failed = operations.get(&key).await.unwrap().unwrap();
        assert_eq!(failed.status(), OperationStatus::Failed);
        assert_eq!(failed.phase(), Some("injected_failure"));

        let now_ms = Utc::now().timestamp_millis().max(1) as u64;
        let expiry = ArtifactExpiry {
            unix_ms: now_ms + ARTIFACT_TTL.as_millis() as u64,
        };
        let replacement: Arc<[u8]> = Arc::from(b"replacement".to_vec());
        service.support_artifacts.artifact_put_gate = None;
        service
            .support_artifacts
            .insert(
                key.clone(),
                principal_id,
                scope.clone(),
                replacement.clone(),
                expiry,
                now_ms,
            )
            .await
            .unwrap();
        let (downloaded, _, _) = service
            .support_artifacts
            .download(&key, principal_id, now_ms)
            .await
            .unwrap();
        assert_eq!(downloaded.as_ref(), replacement.as_ref());

        let audit = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        assert_eq!(
            audit.iter().map(|record| record.action).collect::<Vec<_>>(),
            vec![
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AdminOperationStart,
                SecurityAuditClass::AdminOperationCompletion,
            ]
        );
        assert_eq!(audit.last().unwrap().outcome, SecurityAuditOutcome::Failure);
    }

    #[tokio::test]
    async fn support_artifact_download_limit_covers_open_streams() {
        let security_catalog = test_security_catalog().await;
        let operations = ManagementOperationStore::new(Arc::new(InMemory::new()));
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations,
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog);
        let key = uuid::Uuid::new_v4().to_string();
        let generated = <ManagementService as v1::management_service_server::ManagementService>::generate_support_artifact(
            &service,
            authenticated_request(v1::GenerateSupportArtifactRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                node_id: String::new(),
                idempotency_key: key.clone(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(generated.opaque_id, key);

        let download = || {
            authenticated_request(v1::DownloadSupportArtifactRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                opaque_id: key.clone(),
            })
        };
        let mut streams = Vec::new();
        for _ in 0..8 {
            streams.push(
                <ManagementService as v1::management_service_server::ManagementService>::download_support_artifact(
                    &service,
                    download(),
                )
                .await
                .unwrap(),
            );
        }
        let rejected = match <ManagementService as v1::management_service_server::ManagementService>::download_support_artifact(
            &service,
            download(),
        )
        .await
        {
            Ok(_) => panic!("ninth concurrent support-artifact download was admitted"),
            Err(error) => error,
        };
        assert_eq!(rejected.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            rejected.message(),
            "support artifact download limit reached"
        );

        drop(streams.pop());
        streams.push(
            <ManagementService as v1::management_service_server::ManagementService>::download_support_artifact(
                &service,
                download(),
            )
            .await
            .unwrap(),
        );
        assert_eq!(streams.len(), 8);
    }

    #[tokio::test]
    async fn support_artifact_api_retries_and_streams_exact_sanitized_bytes() {
        let security_catalog = test_security_catalog().await;
        let operations = ManagementOperationStore::new(Arc::new(InMemory::new()));
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations.clone(),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let key = uuid::Uuid::new_v4();
        let request = || {
            authenticated_request(v1::GenerateSupportArtifactRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                node_id: String::new(),
                idempotency_key: key.to_string(),
            })
        };
        let first = <ManagementService as v1::management_service_server::ManagementService>::generate_support_artifact(
            &service,
            request(),
        )
        .await
        .unwrap()
        .into_inner();
        let retry = <ManagementService as v1::management_service_server::ManagementService>::generate_support_artifact(
            &service,
            request(),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(first, retry);
        assert_eq!(first.opaque_id, key.to_string());

        let operation = operations.get(&key.to_string()).await.unwrap().unwrap();
        let generated_at_ms = operation.started_at_ms() as u64;
        assert_eq!(first.expires_at_ms, generated_at_ms + 600_000);
        let expected = format!(
            "{{\"format_version\":1,\"generated_at_ms\":{generated_at_ms},\"scope\":\"cluster\",\"source_version\":\"rockstream:{}\",\"topology_revision\":0,\"active_operations\":1,\"retained_operations\":1,\"node\":null}}",
            env!("CARGO_PKG_VERSION")
        );
        let audit = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        assert_eq!(
            audit.iter().map(|record| record.action).collect::<Vec<_>>(),
            vec![
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AdminOperationStart,
                SecurityAuditClass::AdminOperationCompletion,
            ]
        );

        let response = <ManagementService as v1::management_service_server::ManagementService>::download_support_artifact(
            &service,
            authenticated_request(v1::DownloadSupportArtifactRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                opaque_id: first.opaque_id.clone(),
            }),
        )
        .await
        .unwrap();
        let mut chunks = response.into_inner();
        let chunk = chunks.next().await.unwrap().unwrap();
        assert_eq!(chunk.offset, 0);
        assert!(chunk.final_chunk);
        assert_eq!(chunk.expires_at_ms, first.expires_at_ms);
        assert_eq!(String::from_utf8(chunk.content).unwrap(), expected);
        assert!(chunks.next().await.is_none());

        let audit = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        assert_eq!(
            audit.iter().map(|record| record.action).collect::<Vec<_>>(),
            vec![
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AdminOperationStart,
                SecurityAuditClass::AdminOperationCompletion,
                SecurityAuditClass::AdminOperationStart,
            ]
        );

        let restarted_service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations.clone(),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let retry_after_restart = <ManagementService as v1::management_service_server::ManagementService>::generate_support_artifact(
            &restarted_service,
            request(),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(first, retry_after_restart);
        let audit = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        assert_eq!(
            audit.iter().map(|record| record.action).collect::<Vec<_>>(),
            vec![
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AdminOperationStart,
                SecurityAuditClass::AdminOperationCompletion,
                SecurityAuditClass::AdminOperationStart,
            ]
        );
    }

    #[tokio::test]
    async fn support_artifact_download_rechecks_policy_between_chunks() {
        let security_catalog = test_security_catalog().await;
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let artifact_id = uuid::Uuid::new_v4().to_string();
        let scope = PolicyScope::Cluster;
        let now_ms = Utc::now().timestamp_millis().max(1) as u64;
        let expires_at_ms = now_ms + ARTIFACT_TTL.as_millis() as u64;
        let content = vec![0x5a; 128 * 1024];
        service
            .support_artifacts
            .insert(
                artifact_id.clone(),
                PrincipalId(1),
                scope.clone(),
                Arc::from(content.clone()),
                ArtifactExpiry {
                    unix_ms: expires_at_ms,
                },
                now_ms,
            )
            .await
            .unwrap();

        let mut stream = <ManagementService as v1::management_service_server::ManagementService>::download_support_artifact(
            &service,
            authenticated_request(v1::DownloadSupportArtifactRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                opaque_id: artifact_id.clone(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        let first_chunk = stream.next().await.unwrap().unwrap();
        assert_eq!(first_chunk.offset, 0);
        assert_eq!(first_chunk.expires_at_ms, expires_at_ms);
        assert!(!first_chunk.final_chunk);
        assert_eq!(first_chunk.content.as_slice(), &content[..64 * 1024]);

        let mut principal = security_catalog
            .get_security_principal(PrincipalId(1))
            .await
            .unwrap()
            .unwrap();
        let prior_revision = principal.revision;
        let prior_policy = serde_json::to_string(&(
            principal.enabled,
            &principal.preset_grants,
            &principal.scoped_grants,
        ))
        .unwrap();
        principal
            .preset_grants
            .retain(|grant| grant.preset != PermissionPreset::Operator);
        principal.revision += 1;
        let next_revision = security_catalog.get_revision().await + 1;
        let changed_at_ms = Utc::now().timestamp_millis().max(1) as u64;
        let grant_audit = SecurityAuditRecord {
            format_version: SECURITY_AUDIT_FORMAT_VERSION,
            event_id: format!("support-artifact-grant-revocation-{artifact_id}"),
            timestamp_ms: changed_at_ms,
            actor: AuditIdentity::Verified("principal:1".to_owned()),
            target: AuditField::Known("principal:1".to_owned()),
            scope: AuditField::Known("cluster".to_owned()),
            action: SecurityAuditClass::GrantChange,
            outcome: SecurityAuditOutcome::Success,
            correlation: AuditCorrelation::NotApplicable,
            operation_id: AuditField::Known(next_revision.to_string()),
            policy_revision: AuditField::Known(principal.revision),
            before_state: AuditField::Known(format!(
                "revision={prior_revision};policy={prior_policy}"
            )),
            after_state: AuditField::Known(format!(
                "revision={};policy={}",
                principal.revision,
                serde_json::to_string(&(
                    principal.enabled,
                    &principal.preset_grants,
                    &principal.scoped_grants
                ))
                .unwrap()
            )),
        };
        security_catalog
            .commit_txn(
                CatalogTxn::new(
                    next_revision,
                    next_revision,
                    vec![CatalogMutation::PutSecurityPrincipal {
                        principal,
                        expected_revision: Some(prior_revision),
                        grantor_revision: Some((PrincipalId(1), prior_revision)),
                        audit: grant_audit,
                    }],
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let denial = stream.next().await.unwrap().unwrap_err();
        assert_eq!(denial.code(), tonic::Code::PermissionDenied);
        assert_eq!(denial.message(), "management action is not authorized");
        assert!(stream.next().await.is_none());

        let audits = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        assert_eq!(
            audits
                .iter()
                .map(|record| record.action)
                .collect::<Vec<_>>(),
            vec![
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AdminOperationStart,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AuthorizationDenial,
            ]
        );
        let denied = audits.last().unwrap();
        assert_eq!(
            denied.actor,
            AuditIdentity::Verified("principal:1".to_owned())
        );
        assert_eq!(
            denied.target,
            AuditField::Known("SupportDownload".to_owned())
        );
        assert_eq!(
            denied.scope,
            AuditField::Known(
                serde_json::to_string(&PolicyScope::Artifact {
                    opaque_id: artifact_id,
                })
                .unwrap()
            )
        );
        assert_eq!(denied.outcome, SecurityAuditOutcome::Denied);
        assert_eq!(
            denied.policy_revision,
            AuditField::Known(prior_revision + 1)
        );
        assert_eq!(denied.correlation, AuditCorrelation::Unknown);
        assert_eq!(denied.operation_id, AuditField::NotApplicable);
        assert_eq!(denied.before_state, AuditField::NotApplicable);
        assert_eq!(denied.after_state, AuditField::NotApplicable);
    }

    #[tokio::test]
    async fn security_audit_history_is_range_authorized_and_paginated() {
        let security_catalog = test_security_catalog().await;
        let from_timestamp_ms = Utc::now().timestamp_millis().max(1) as u64 + 60_000;
        let events = (0..4)
            .map(|index| SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!("audit-history-{index}"),
                timestamp_ms: from_timestamp_ms + index,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known(if index == 3 {
                    "x".repeat(MAX_MESSAGE_BYTES)
                } else {
                    "audit-history-test".to_owned()
                }),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AuthenticationSuccess,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::NotApplicable,
                operation_id: AuditField::NotApplicable,
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::NotApplicable,
            })
            .collect::<Vec<_>>();
        let revision = security_catalog.get_revision().await;
        security_catalog
            .commit_txn(
                CatalogTxn::new(
                    revision + 1,
                    revision + 1,
                    events
                        .iter()
                        .cloned()
                        .map(CatalogMutation::AppendSecurityAudit)
                        .collect(),
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let operations = ManagementOperationStore::new(Arc::new(InMemory::new()));
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations,
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let granted_range = PolicyScope::AuditRange {
            from_ms: Some(from_timestamp_ms + 1),
            to_ms: Some(from_timestamp_ms + 3),
        };
        let grant_operation_id = uuid::Uuid::new_v4().to_string();
        let grant_response = <ManagementService as v1::management_service_server::ManagementService>::set_security_principal_grants(
            &service,
            authenticated_request(v1::SetSecurityPrincipalGrantsRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                principal_id: 2,
                expected_revision: 1,
                expected_grantor_revision: 1,
                idempotency_key: grant_operation_id,
                preset_grants: vec![v1::SecurityPresetGrant {
                    preset: "operator".to_owned(),
                    scope_json: serde_json::to_string(&PolicyScope::Cluster).unwrap(),
                }],
                scoped_grants: vec![v1::SecurityActionGrant {
                    action: "security_audit_read".to_owned(),
                    scope_json: serde_json::to_string(&granted_range).unwrap(),
                }],
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(grant_response.operation.unwrap().state, "succeeded");

        let audit_request = |principal_id,
                             certificate_sha256,
                             from_timestamp_ms,
                             to_timestamp_ms,
                             page_size,
                             page_token| {
            let mut request = Request::new(v1::ListSecurityAuditRecordsRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                from_timestamp_ms,
                to_timestamp_ms,
                page_size,
                page_token,
            });
            request.extensions_mut().insert(ManagementConnectionInfo {
                certificate_sha256,
                principal_id,
                closed: Arc::new(AtomicBool::new(false)),
            });
            request
        };
        let mut first_page = <ManagementService as v1::management_service_server::ManagementService>::list_security_audit_records(
            &service,
            audit_request(
                PrincipalId(2),
                [8; 32],
                Some(from_timestamp_ms + 1),
                Some(from_timestamp_ms + 2),
                1,
                String::new(),
            ),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            first_page.protocol_version,
            rockstream_management_proto::PROTOCOL_VERSION
        );
        assert_eq!(
            first_page.source_version,
            format!("security-audit-records:v{SECURITY_AUDIT_FORMAT_VERSION}")
        );
        assert!(chrono::DateTime::parse_from_rfc3339(&first_page.observed_at).is_ok());
        assert_eq!(
            first_page.records_json,
            vec![serde_json::to_string(&events[1]).unwrap()]
        );
        assert!(!first_page.next_page_token.is_empty());

        let next_page_token = std::mem::take(&mut first_page.next_page_token);
        let second_page = <ManagementService as v1::management_service_server::ManagementService>::list_security_audit_records(
            &service,
            audit_request(
                PrincipalId(2),
                [8; 32],
                Some(from_timestamp_ms + 1),
                Some(from_timestamp_ms + 2),
                1,
                next_page_token.clone(),
            ),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            second_page.records_json,
            vec![serde_json::to_string(&events[2]).unwrap()]
        );
        assert!(second_page.next_page_token.is_empty());

        let bounded_page = <ManagementService as v1::management_service_server::ManagementService>::list_security_audit_records(
            &service,
            audit_request(
                PrincipalId(2),
                [8; 32],
                Some(from_timestamp_ms + 1),
                Some(from_timestamp_ms + 3),
                3,
                String::new(),
            ),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            bounded_page.records_json,
            vec![
                serde_json::to_string(&events[1]).unwrap(),
                serde_json::to_string(&events[2]).unwrap(),
            ]
        );
        let bounded_page_token = security_audit_page_token(
            &events[2],
            Some(from_timestamp_ms + 1),
            Some(from_timestamp_ms + 3),
        )
        .unwrap();
        assert_eq!(bounded_page.next_page_token, bounded_page_token);
        let oversized_record = <ManagementService as v1::management_service_server::ManagementService>::list_security_audit_records(
            &service,
            audit_request(
                PrincipalId(2),
                [8; 32],
                Some(from_timestamp_ms + 1),
                Some(from_timestamp_ms + 3),
                3,
                bounded_page_token,
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(oversized_record.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            oversized_record.message(),
            "security audit record exceeds the management response size limit"
        );

        let changed_range = <ManagementService as v1::management_service_server::ManagementService>::list_security_audit_records(
            &service,
            audit_request(
                PrincipalId(1),
                [7; 32],
                Some(from_timestamp_ms),
                Some(from_timestamp_ms + 2),
                1,
                next_page_token,
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(changed_range.code(), tonic::Code::InvalidArgument);
        assert_eq!(changed_range.message(), "invalid page token");

        let denied_peer = ManagementConnectionInfo {
            certificate_sha256: [8; 32],
            principal_id: PrincipalId(2),
            closed: Arc::new(AtomicBool::new(false)),
        };
        let mut denied_request = audit_request(
            PrincipalId(2),
            [8; 32],
            Some(from_timestamp_ms),
            Some(from_timestamp_ms + 2),
            1,
            String::new(),
        );
        denied_request.extensions_mut().insert(denied_peer.clone());
        let denied = <ManagementService as v1::management_service_server::ManagementService>::list_security_audit_records(
            &service,
            denied_request,
        )
        .await
        .unwrap_err();
        assert_eq!(denied.code(), tonic::Code::PermissionDenied);
        assert_eq!(denied.message(), "management action is not authorized");
        assert!(!denied_peer.is_closed());

        let mut forbidden_grants_request = Request::new(v1::ListSecurityPrincipalsRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            page_size: 0,
            page_token: String::new(),
        });
        forbidden_grants_request
            .extensions_mut()
            .insert(ManagementConnectionInfo {
                certificate_sha256: [8; 32],
                principal_id: PrincipalId(2),
                closed: Arc::new(AtomicBool::new(false)),
            });
        let forbidden_grants = <ManagementService as v1::management_service_server::ManagementService>::list_security_principals(
            &service,
            forbidden_grants_request,
        )
        .await
        .unwrap_err();
        assert_eq!(forbidden_grants.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            forbidden_grants.message(),
            "management action is not authorized"
        );

        let audit = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        let denial = audit
            .iter()
            .find(|record| {
                record.action == SecurityAuditClass::AuthorizationDenial
                    && record.target == AuditField::Known("SecurityAuditRead".to_owned())
            })
            .unwrap();
        let event_id = denial
            .event_id
            .strip_prefix("management-denial-")
            .expect("range denial audit event");
        assert!(uuid::Uuid::parse_str(event_id).is_ok());
        assert!(denial.timestamp_ms > 0);
        let mut normalized_denial = denial.clone();
        normalized_denial.event_id = "<event_id>".to_owned();
        normalized_denial.timestamp_ms = 0;
        assert_eq!(
            normalized_denial,
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: "<event_id>".to_owned(),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:2".to_owned()),
                target: AuditField::Known("SecurityAuditRead".to_owned()),
                scope: AuditField::Known(
                    serde_json::to_string(&PolicyScope::AuditRange {
                        from_ms: Some(from_timestamp_ms),
                        to_ms: Some(from_timestamp_ms + 2),
                    })
                    .unwrap()
                ),
                action: SecurityAuditClass::AuthorizationDenial,
                outcome: SecurityAuditOutcome::Denied,
                correlation: AuditCorrelation::Unknown,
                operation_id: AuditField::NotApplicable,
                policy_revision: AuditField::Known(2),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::NotApplicable,
            }
        );
    }

    #[tokio::test]
    async fn abandoned_support_artifact_operation_expires_with_durable_audit() {
        let security_catalog = test_security_catalog().await;
        let operations = ManagementOperationStore::new(Arc::new(InMemory::new()));
        let key = uuid::Uuid::new_v4().to_string();
        let now_ms = Utc::now().timestamp_millis().max(1);
        let accepted = operations
            .accept_idempotent(
                &key,
                rockstream_management_proto::PROTOCOL_VERSION as u16,
                &SupportArtifactDigest {
                    principal_id: 1,
                    node_id: None,
                },
                key.clone(),
                crate::management_store::OperationKind::GenerateSupportArtifact,
                now_ms - ARTIFACT_TTL.as_millis() as i64 - 1,
            )
            .await
            .unwrap();
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            operations.clone(),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());

        service.expire_support_artifact_operation(&accepted).await;

        let expired = operations.get(&key).await.unwrap().unwrap();
        assert_eq!(expired.status(), OperationStatus::Failed);
        assert_eq!(expired.phase(), Some("expired_before_generation"));
        let audit = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        assert_eq!(
            audit.iter().map(|record| record.action).collect::<Vec<_>>(),
            vec![
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::GrantChange,
                SecurityAuditClass::AdminOperationCompletion,
            ]
        );
        let expiry_audit = audit.last().unwrap();
        assert_eq!(
            expiry_audit.actor,
            AuditIdentity::Verified("principal:1".to_owned())
        );
        assert_eq!(
            expiry_audit.correlation,
            AuditCorrelation::Observed(key.clone())
        );
        assert_eq!(expiry_audit.policy_revision, AuditField::Unknown);
        assert_eq!(expiry_audit.outcome, SecurityAuditOutcome::Failure);
    }

    #[tokio::test]
    async fn cluster_status_reports_request_and_ack_waiter_fill_and_recovery() {
        let mut service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(test_security_catalog().await);
        let migration_waiters: ManagementAckWaiters =
            Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        let backup_waiters: ManagementAckWaiters =
            Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        service.migration_waiters = Some(migration_waiters.clone());
        service.backup_waiters = Some(backup_waiters.clone());
        let (migration_sender, _migration_receiver) =
            tokio::sync::oneshot::channel::<WorkerMessage>();
        let (backup_sender, _backup_receiver) = tokio::sync::oneshot::channel::<WorkerMessage>();
        migration_waiters
            .lock()
            .await
            .insert("migration".to_owned(), migration_sender);
        backup_waiters
            .lock()
            .await
            .insert("backup".to_owned(), backup_sender);

        let full = cluster_status(&service).await.unwrap();
        assert_eq!(full.request_fill, 1);
        assert_eq!(full.request_capacity, 64);
        assert_eq!(full.ack_waiter_fill, 2);
        assert_eq!(full.ack_waiter_capacity, 128);

        migration_waiters.lock().await.remove("migration");
        backup_waiters.lock().await.remove("backup");
        let recovered = cluster_status(&service).await.unwrap();
        assert_eq!(recovered.ack_waiter_fill, 0);
        assert_eq!(recovered.ack_waiter_capacity, 128);

        let mut permits = (0..MAX_MANAGEMENT_REQUESTS)
            .map(|_| service.request_gate.clone().try_acquire_owned().unwrap())
            .collect::<Vec<_>>();
        let saturated = cluster_status(&service).await.unwrap_err();
        assert_eq!(saturated.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            saturated.message(),
            "management request limit of 64 reached"
        );
        permits.pop();
        let after_release = cluster_status(&service).await.unwrap();
        assert_eq!(after_release.request_fill, 64);
        assert_eq!(after_release.request_capacity, 64);
        drop(permits);
        let after_recovery = cluster_status(&service).await.unwrap();
        assert_eq!(after_recovery.request_fill, 1);
    }

    #[tokio::test]
    async fn operator_cannot_list_security_principals_and_denial_keeps_session_open() {
        let security_catalog = test_security_catalog().await;
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let peer = ManagementConnectionInfo {
            certificate_sha256: [8; 32],
            principal_id: PrincipalId(2),
            closed: Arc::new(AtomicBool::new(false)),
        };
        let mut request = Request::new(v1::ListSecurityPrincipalsRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            page_size: 0,
            page_token: String::new(),
        });
        request.extensions_mut().insert(peer.clone());

        let error = <ManagementService as v1::management_service_server::ManagementService>::list_security_principals(
            &service, request,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
        assert_eq!(error.message(), "management action is not authorized");
        assert!(!peer.is_closed());

        let records = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        let denial = records
            .iter()
            .find(|record| record.action == SecurityAuditClass::AuthorizationDenial)
            .unwrap();
        assert_eq!(
            &SecurityAuditRecord {
                event_id: String::new(),
                timestamp_ms: 0,
                ..denial.clone()
            },
            &SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: String::new(),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:2".to_owned()),
                target: AuditField::Known("PrincipalManage".to_owned()),
                scope: AuditField::Known("\"cluster\"".to_owned()),
                action: SecurityAuditClass::AuthorizationDenial,
                outcome: SecurityAuditOutcome::Denied,
                correlation: AuditCorrelation::Unknown,
                operation_id: AuditField::NotApplicable,
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::NotApplicable,
            }
        );
    }

    #[tokio::test]
    async fn service_principal_creation_is_revision_checked_idempotent_and_audited() {
        let security_catalog = test_security_catalog().await;
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let scope = PolicyScope::Secret {
            namespace: "finance".to_owned(),
            name: "ledger".to_owned(),
            consumer: Some(PrincipalId(3)),
        };
        let grant = ScopedActionGrant {
            action: SecurityAction::SecretUse,
            scope: scope.clone(),
        };
        let principal = SecurityPrincipal {
            format_version: rockstream_types::authorization::SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(3),
            display_name: "Ledger service".to_owned(),
            enabled: true,
            revision: 1,
            login_methods: vec![rockstream_types::authorization::LoginMethod::Service {
                service_id: "ledger-worker".to_owned(),
            }],
            preset_grants: Vec::new(),
            scoped_grants: vec![grant.clone()],
        };
        let operation_id = "5c3c4d67-2b81-4b02-88e8-6d28af07f123".to_owned();
        let request = v1::CreateServicePrincipalRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: principal.id.0,
            display_name: principal.display_name.clone(),
            service_id: "ledger-worker".to_owned(),
            expected_grantor_revision: 1,
            idempotency_key: operation_id.clone(),
            scoped_grants: vec![v1::SecurityActionGrant {
                action: "secret_use".to_owned(),
                scope_json: serde_json::to_string(&scope).unwrap(),
            }],
        };

        let mut stale_request = request.clone();
        stale_request.expected_grantor_revision = 2;
        stale_request.idempotency_key = "b147cc48-cc70-4bb4-88b1-80f82d74e1cf".to_owned();
        let stale = <ManagementService as v1::management_service_server::ManagementService>::create_service_principal(
            &service,
            authenticated_request(stale_request),
        )
        .await
        .unwrap_err();
        assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            stale.message(),
            "grantor authority or reviewed revision is no longer current"
        );
        assert!(security_catalog
            .get_security_principal(principal.id)
            .await
            .unwrap()
            .is_none());

        let digest = SecurityPrincipalCreateDigest {
            deployment_id: service.deployment_fingerprint(),
            principal: principal.clone(),
            grantor_id: 1,
            grantor_revision: 1,
            certificate_sha256: hex::encode([7; 32]),
        };
        let fingerprint = security_principal_create_fingerprint(&digest).unwrap();
        let created = <ManagementService as v1::management_service_server::ManagementService>::create_service_principal(
            &service,
            authenticated_request(request.clone()),
        )
        .await
        .unwrap()
        .into_inner();
        let expected_principal = v1::SecurityPrincipal {
            principal_id: 3,
            display_name: "Ledger service".to_owned(),
            enabled: true,
            revision: 1,
            preset_grants: Vec::new(),
            scoped_grants: vec![v1::SecurityActionGrant {
                action: "secret_use".to_owned(),
                scope_json: serde_json::to_string(&scope).unwrap(),
            }],
            effective_permissions: vec![v1::SecurityActionGrant {
                action: "secret_use".to_owned(),
                scope_json: serde_json::to_string(&scope).unwrap(),
            }],
            service_ids: vec!["ledger-worker".to_owned()],
        };
        assert_eq!(
            created.protocol_version,
            rockstream_management_proto::PROTOCOL_VERSION
        );
        assert_eq!(created.principal, Some(expected_principal));

        security_catalog.refresh().await.unwrap();
        assert_eq!(
            security_catalog
                .get_security_principal(principal.id)
                .await
                .unwrap(),
            Some(principal.clone())
        );
        let audit_before_retry = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        let mut operation_audit: Vec<_> = audit_before_retry
            .iter()
            .filter(|record| record.operation_id == AuditField::Known(operation_id.clone()))
            .cloned()
            .collect();
        operation_audit.sort_by(|left, right| left.event_id.cmp(&right.event_id));
        for record in &mut operation_audit {
            assert!(record.timestamp_ms > 0);
            record.timestamp_ms = 0;
        }
        let after_state = security_principal_policy_state(&principal).unwrap();
        let mut expected_audit = vec![
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!("management-service-principal-create-start:{operation_id}"),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known("principal:3".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationStart,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.clone()),
                operation_id: AuditField::Known(operation_id.clone()),
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(format!("request_sha256:{fingerprint}")),
            },
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!("management-service-principal-create:{operation_id}"),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known("principal:3".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::GrantChange,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.clone()),
                operation_id: AuditField::Known(operation_id.clone()),
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(after_state.clone()),
            },
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!("management-service-principal-create-completion:{operation_id}"),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known("principal:3".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(operation_id.clone()),
                operation_id: AuditField::Known(operation_id.clone()),
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(after_state),
            },
        ];
        expected_audit.sort_by(|left, right| left.event_id.cmp(&right.event_id));
        assert_eq!(operation_audit, expected_audit);

        let retry = <ManagementService as v1::management_service_server::ManagementService>::create_service_principal(
            &service,
            authenticated_request(request.clone()),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(retry, created);
        assert_eq!(
            security_catalog
                .list_security_audit_records()
                .await
                .unwrap(),
            audit_before_retry
        );

        let mut reused_key = request;
        reused_key.service_id = "other-service".to_owned();
        let conflict = <ManagementService as v1::management_service_server::ManagementService>::create_service_principal(
            &service,
            authenticated_request(reused_key),
        )
        .await
        .unwrap_err();
        assert_eq!(conflict.code(), tonic::Code::AlreadyExists);
        assert_eq!(
            security_catalog
                .list_security_audit_records()
                .await
                .unwrap(),
            audit_before_retry
        );

        let mut operator_request = Request::new(v1::CreateServicePrincipalRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: 4,
            display_name: "Denied service".to_owned(),
            service_id: "denied-service".to_owned(),
            expected_grantor_revision: 1,
            idempotency_key: "7194df45-65bf-4e17-a29e-f71184370872".to_owned(),
            scoped_grants: Vec::new(),
        });
        operator_request
            .extensions_mut()
            .insert(ManagementConnectionInfo {
                certificate_sha256: [8; 32],
                principal_id: PrincipalId(2),
                closed: Arc::new(AtomicBool::new(false)),
            });
        let denied = <ManagementService as v1::management_service_server::ManagementService>::create_service_principal(
            &service,
            operator_request,
        )
        .await
        .unwrap_err();
        assert_eq!(denied.code(), tonic::Code::PermissionDenied);
        assert!(security_catalog
            .get_security_principal(PrincipalId(4))
            .await
            .unwrap()
            .is_none());
        let capabilities = <ManagementService as v1::management_service_server::ManagementService>::get_capabilities(
            &service,
            authenticated_request(v1::GetCapabilitiesRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert!(capabilities
            .capabilities
            .contains(&"CreateServicePrincipal".to_owned()));
    }

    #[tokio::test]
    async fn concurrent_administrator_deletions_cannot_remove_both_administrators() {
        let security_catalog = test_security_catalog().await;
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let promoted = <ManagementService as v1::management_service_server::ManagementService>::set_security_principal_grants(
            &service,
            authenticated_request(v1::SetSecurityPrincipalGrantsRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                principal_id: 2,
                expected_revision: 1,
                expected_grantor_revision: 1,
                idempotency_key: "9d7481f5-f529-4a36-b09f-6de39c8fd56a".to_owned(),
                preset_grants: vec![
                    v1::SecurityPresetGrant {
                        preset: "administrator".to_owned(),
                        scope_json: serde_json::to_string(&PolicyScope::Cluster).unwrap(),
                    },
                    v1::SecurityPresetGrant {
                        preset: "operator".to_owned(),
                        scope_json: serde_json::to_string(&PolicyScope::Cluster).unwrap(),
                    },
                ],
                scoped_grants: Vec::new(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            promoted.protocol_version,
            rockstream_management_proto::PROTOCOL_VERSION
        );
        assert_eq!(promoted.operation.unwrap().state, "succeeded");

        let second_admin = SecurityPrincipal {
            format_version: SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(2),
            display_name: "management-test-operator-only".to_owned(),
            enabled: true,
            revision: 2,
            login_methods: vec![LoginMethod::Mtls {
                certificate_sha256: [8; 32],
            }],
            preset_grants: vec![
                ScopedPresetGrant {
                    preset: PermissionPreset::Administrator,
                    scope: PolicyScope::Cluster,
                },
                ScopedPresetGrant {
                    preset: PermissionPreset::Operator,
                    scope: PolicyScope::Cluster,
                },
            ],
            scoped_grants: Vec::new(),
        };
        assert_eq!(
            security_catalog
                .get_security_principal(PrincipalId(2))
                .await
                .unwrap(),
            Some(second_admin.clone())
        );
        let first_admin = security_catalog
            .get_security_principal(PrincipalId(1))
            .await
            .unwrap()
            .unwrap();

        let as_second_admin = |body| {
            let mut request = Request::new(body);
            request.extensions_mut().insert(ManagementConnectionInfo {
                certificate_sha256: [8; 32],
                principal_id: PrincipalId(2),
                closed: Arc::new(AtomicBool::new(false)),
            });
            request
        };
        let delete_first = v1::DeleteSecurityPrincipalRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: 1,
            expected_revision: 1,
            expected_grantor_revision: 2,
            idempotency_key: "a066ad15-2bf6-4ad7-81af-b78cc30263e0".to_owned(),
        };
        let delete_second = v1::DeleteSecurityPrincipalRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: 2,
            expected_revision: 2,
            expected_grantor_revision: 1,
            idempotency_key: "d7a6409a-7770-4ef2-b60d-92c6226fda6a".to_owned(),
        };
        let (first, second) = tokio::join!(
            <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
                &service,
                as_second_admin(delete_first),
            ),
            <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
                &service,
                authenticated_request(delete_second),
            ),
        );

        let (deleted, rejected, survivor) = match (first, second) {
            (Ok(deleted), Err(rejected)) => (deleted.into_inner(), rejected, second_admin),
            (Err(rejected), Ok(deleted)) => (deleted.into_inner(), rejected, first_admin),
            _ => panic!("exactly one concurrent administrator deletion must succeed"),
        };
        let deleted_revision = match deleted.principal_id {
            1 => 2,
            2 => 3,
            _ => panic!("only the two concurrent administrators may be deleted"),
        };
        assert_eq!(
            deleted.protocol_version,
            rockstream_management_proto::PROTOCOL_VERSION
        );
        assert_eq!(deleted.deleted_revision, deleted_revision);
        assert!(deleted.operation_id.parse::<u64>().is_ok_and(|id| id > 0));
        let rejection = (rejected.code(), rejected.message());
        assert!(
            matches!(
                rejection,
                (
                    tonic::Code::FailedPrecondition,
                    "granting principal is unavailable"
                ) | (
                    tonic::Code::Unauthenticated,
                    "management identity is no longer enabled"
                ) | (
                    tonic::Code::FailedPrecondition,
                    "principal deletion conflicts with current security policy"
                )
            ),
            "unexpected concurrent administrator deletion rejection: {rejection:?}"
        );
        assert_eq!(
            security_catalog.list_security_principals().await.unwrap(),
            vec![survivor]
        );
    }

    #[tokio::test]
    async fn principal_deletion_is_revision_checked_idempotent_and_audited() {
        let object_store = Arc::new(InMemory::new());
        let security_catalog = test_security_catalog_with_store(object_store.clone()).await;
        let service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(security_catalog.clone());
        let principal = SecurityPrincipal {
            format_version: rockstream_types::authorization::SECURITY_PRINCIPAL_FORMAT_VERSION,
            id: PrincipalId(3),
            display_name: "Deletion target".to_owned(),
            enabled: true,
            revision: 1,
            login_methods: vec![rockstream_types::authorization::LoginMethod::Service {
                service_id: "deletion-target".to_owned(),
            }],
            preset_grants: Vec::new(),
            scoped_grants: Vec::new(),
        };
        let created = <ManagementService as v1::management_service_server::ManagementService>::create_service_principal(
            &service,
            authenticated_request(v1::CreateServicePrincipalRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                principal_id: principal.id.0,
                display_name: principal.display_name.clone(),
                service_id: "deletion-target".to_owned(),
                expected_grantor_revision: 1,
                idempotency_key: "c0f3c740-dcfe-4b4a-b7ef-a40a1a67fda1".to_owned(),
                scoped_grants: Vec::new(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(
            created.principal,
            Some(security_principal_response(principal.clone()).unwrap())
        );

        let request = v1::DeleteSecurityPrincipalRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: principal.id.0,
            expected_revision: 1,
            expected_grantor_revision: 1,
            idempotency_key: "5fbd04ca-bb0b-43df-9e55-d0b6f4475aef".to_owned(),
        };
        let mut stale_grantor = request.clone();
        stale_grantor.expected_grantor_revision = 2;
        stale_grantor.idempotency_key = "cd900848-6d68-45b4-9681-004761b88cda".to_owned();
        let stale = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &service,
            authenticated_request(stale_grantor),
        )
        .await
        .unwrap_err();
        assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            stale.message(),
            "grantor authority or reviewed revision is no longer current"
        );

        let mut stale_target = request.clone();
        stale_target.expected_revision = 2;
        stale_target.idempotency_key = "bac13606-4b9e-490a-8e29-0f46d10b59d9".to_owned();
        let stale = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &service,
            authenticated_request(stale_target),
        )
        .await
        .unwrap_err();
        assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            stale.message(),
            "security principal revision is no longer current"
        );

        let last_admin = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &service,
            authenticated_request(v1::DeleteSecurityPrincipalRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                principal_id: 1,
                expected_revision: 1,
                expected_grantor_revision: 1,
                idempotency_key: "7e675c59-4661-4ac1-a776-50a2abf30c55".to_owned(),
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(last_admin.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            last_admin.message(),
            "principal deletion would remove the last management administrator"
        );
        assert!(security_catalog
            .get_security_principal(PrincipalId(1))
            .await
            .unwrap()
            .is_some());
        assert!(security_catalog
            .get_security_principal(principal.id)
            .await
            .unwrap()
            .is_some());

        let (deleted, concurrent_retry) = tokio::join!(
            <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
                &service,
                authenticated_request(request.clone()),
            ),
            <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
                &service,
                authenticated_request(request.clone()),
            ),
        );
        let deleted = deleted.unwrap().into_inner();
        assert_eq!(concurrent_retry.unwrap().into_inner(), deleted);
        assert!(security_catalog
            .get_security_principal(principal.id)
            .await
            .unwrap()
            .is_none());

        let grant_event_id = format!("management-principal-delete:{}", request.idempotency_key);
        let operation_id = match security_catalog
            .get_security_audit_record(&grant_event_id)
            .await
            .unwrap()
            .unwrap()
            .operation_id
        {
            AuditField::Known(operation_id) => operation_id,
            _ => panic!("successful deletion must record its catalog operation ID"),
        };
        assert!(operation_id.parse::<u64>().is_ok_and(|id| id > 0));
        assert_eq!(
            deleted,
            v1::DeleteSecurityPrincipalResponse {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
                principal_id: principal.id.0,
                deleted_revision: 2,
                operation_id: operation_id.clone(),
            }
        );
        let before_state = security_principal_policy_state(&principal).unwrap();
        let change = SecurityPrincipalDeleteDigest {
            deployment_id: service.deployment_fingerprint(),
            principal_id: principal.id.0,
            expected_revision: 1,
            grantor_id: 1,
            grantor_revision: 1,
            certificate_sha256: hex::encode([7; 32]),
        };
        let fingerprint = security_principal_delete_fingerprint(&change).unwrap();
        let mut operation_audit: Vec<_> = security_catalog
            .list_security_audit_records()
            .await
            .unwrap()
            .into_iter()
            .filter(|record| {
                record.correlation == AuditCorrelation::Observed(request.idempotency_key.clone())
            })
            .collect();
        operation_audit.sort_by(|left, right| left.event_id.cmp(&right.event_id));
        for record in &mut operation_audit {
            assert!(record.timestamp_ms > 0);
            record.timestamp_ms = 0;
        }
        let expected_audit = vec![
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!("management-principal-delete:{}", request.idempotency_key),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known("principal:3".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::GrantChange,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(request.idempotency_key.clone()),
                operation_id: AuditField::Known(operation_id.clone()),
                policy_revision: AuditField::Known(2),
                before_state: AuditField::Known(before_state.clone()),
                after_state: AuditField::NotApplicable,
            },
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!(
                    "management-principal-delete-completion:{}",
                    request.idempotency_key
                ),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known("principal:3".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationCompletion,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(request.idempotency_key.clone()),
                operation_id: AuditField::Known(operation_id.clone()),
                policy_revision: AuditField::Known(2),
                before_state: AuditField::Known(before_state),
                after_state: AuditField::Known("deleted".to_owned()),
            },
            SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: format!(
                    "management-principal-delete-start:{}",
                    request.idempotency_key
                ),
                timestamp_ms: 0,
                actor: AuditIdentity::Verified("principal:1".to_owned()),
                target: AuditField::Known("principal:3".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::AdminOperationStart,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::Observed(request.idempotency_key.clone()),
                operation_id: AuditField::Known(request.idempotency_key.clone()),
                policy_revision: AuditField::Known(1),
                before_state: AuditField::NotApplicable,
                after_state: AuditField::Known(format!("request_sha256:{fingerprint}")),
            },
        ];
        let mut expected_audit = expected_audit;
        expected_audit.sort_by(|left, right| left.event_id.cmp(&right.event_id));
        assert_eq!(operation_audit, expected_audit);

        let audit_before_retry = security_catalog
            .list_security_audit_records()
            .await
            .unwrap();
        let retry = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &service,
            authenticated_request(request.clone()),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(retry, deleted);
        assert_eq!(
            security_catalog
                .list_security_audit_records()
                .await
                .unwrap(),
            audit_before_retry
        );

        let restarted_catalog = Arc::new(rockstream_storage::catalog::DurableCatalogStore::new(
            object_store,
            "management-test",
        ));
        restarted_catalog.refresh().await.unwrap();
        let restarted_service = ManagementService::new(
            TopologyCatalog::new(),
            ShardManager::new(),
            ManagementOperationStore::new(Arc::new(InMemory::new())),
            NodeConfig::default(),
        )
        .with_security_catalog(restarted_catalog.clone());
        let restarted_retry = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &restarted_service,
            authenticated_request(request.clone()),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(restarted_retry, deleted);
        assert_eq!(
            restarted_catalog
                .list_security_audit_records()
                .await
                .unwrap(),
            audit_before_retry
        );

        let mut reused_key = request.clone();
        reused_key.expected_revision = 2;
        let conflict = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &service,
            authenticated_request(reused_key),
        )
        .await
        .unwrap_err();
        assert_eq!(conflict.code(), tonic::Code::AlreadyExists);
        assert_eq!(
            conflict.message(),
            "idempotency key is bound to another principal-deletion request"
        );
        assert_eq!(
            security_catalog
                .list_security_audit_records()
                .await
                .unwrap(),
            audit_before_retry
        );

        let mut operator_request = Request::new(v1::DeleteSecurityPrincipalRequest {
            protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            principal_id: 2,
            expected_revision: 1,
            expected_grantor_revision: 1,
            idempotency_key: "91cdfba0-b030-40b3-b465-1dba98f77c03".to_owned(),
        });
        operator_request
            .extensions_mut()
            .insert(ManagementConnectionInfo {
                certificate_sha256: [8; 32],
                principal_id: PrincipalId(2),
                closed: Arc::new(AtomicBool::new(false)),
            });
        let denied = <ManagementService as v1::management_service_server::ManagementService>::delete_security_principal(
            &service,
            operator_request,
        )
        .await
        .unwrap_err();
        assert_eq!(denied.code(), tonic::Code::PermissionDenied);
        assert_eq!(denied.message(), "management action is not authorized");
        assert!(security_catalog
            .get_security_principal(PrincipalId(2))
            .await
            .unwrap()
            .is_some());

        let capabilities = <ManagementService as v1::management_service_server::ManagementService>::get_capabilities(
            &service,
            authenticated_request(v1::GetCapabilitiesRequest {
                protocol_version: rockstream_management_proto::PROTOCOL_VERSION,
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert!(capabilities
            .capabilities
            .contains(&"DeleteSecurityPrincipal".to_owned()));
    }
}
