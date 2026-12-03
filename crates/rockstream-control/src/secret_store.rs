//! SlateDB-backed secret storage and lifecycle management (v0.55.1).

use crate::audit::{AuditEvent, FileAuditLog};
use crate::kek::{
    envelope_decrypt_secret, envelope_encrypt_secret, rotate_secret_kek, KekError, KekProvider,
    RetainedKekProvider,
};
use crate::management_store::{
    ManagementOperationStore, OperationKind, OperationRecord, OperationStatus, OperationStoreError,
    OperationUpdate, SecretRotationOperationRequest,
};
use parking_lot::RwLock;
use rockstream_storage::catalog::{CatalogMutation, CatalogStore, CatalogTxn};
use rockstream_types::authorization::{
    AuditCorrelation, AuditField, AuditIdentity, PolicyScope, SecurityAuditClass,
    SecurityAuditOutcome, SecurityAuditRecord, SECURITY_AUDIT_FORMAT_VERSION,
};
use rockstream_types::error_code::{
    ErrorCode, RS_2420, RS_2421, RS_2422, RS_2423, RS_2424, RS_2425, RS_2426, RS_3601,
};
use rockstream_types::secret::{
    EncryptedSecret, Secret, SecretMetadata, SecretRotation, SecretToken, SecretType,
    MAX_WORKER_SECRET_TOKEN_PAYLOAD_BYTES,
};
use slatedb::{Db, WriteBatch};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{
    watch, OwnedRwLockReadGuard, OwnedSemaphorePermit, RwLock as AsyncRwLock, Semaphore,
};

type SecretReferenceKey = (u128, String);
type SecretReferences = HashMap<SecretReferenceKey, HashSet<String>>;

/// Prefix for secrets stored in the SlateDB catalog: `0x01 0x0B`.
pub const CATALOG_SECRETS_PREFIX: [u8; 2] = [0x01, 0x0B];
const SECURITY_AUDIT_OUTBOX_PREFIX: &[u8] = b"security-audit-outbox/";

/// Maximum number of secrets that can be stored per namespace.
pub const MAX_SECRETS_PER_NAMESPACE: usize = 100_000;
/// Maximum number of in-memory secrets retained by a process without SlateDB.
pub const MAX_IN_MEMORY_SECRETS: usize = 1_000_000;
/// Maximum number of callers waiting to enter secret-store rotation locks.
pub const MAX_SECRET_STORE_WAITERS: usize = 64;
/// Maximum number of entries staged by one KEK rotation, including its audit outbox record.
pub const MAX_KEK_ROTATION_STAGED_ENTRIES: usize = MAX_IN_MEMORY_SECRETS;
/// Maximum serialized values retained by one KEK rotation batch.
pub const MAX_KEK_ROTATION_STAGING_BYTES: usize = 64 * 1024 * 1024;
/// Maximum lifetime for a worker credential before current policy must be checked again.
pub const MAX_WORKER_SECRET_TOKEN_TTL_SECS: u64 = 60;
/// Maximum number of source/sink references retained for one secret.
pub const MAX_SECRET_REFERENCES: usize = 10_000;
/// Maximum number of source/sink references retained by one process.
pub const MAX_TOTAL_SECRET_REFERENCES: usize = 1_000_000;
/// One latest rotation notification is retained per store.
pub const SECRET_ROTATION_CHANNEL_CAPACITY: usize = 1;

/// Fill levels for bounded secret-store scans and in-memory state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretStoreMetricsSnapshot {
    pub secret_scan_fill_level: usize,
    pub reference_fill_level: usize,
    pub in_memory_fill_level: usize,
    pub rotation_fill_level: usize,
    pub rotation_waiter_fill_level: usize,
    pub kek_rotation_staging_fill_level: usize,
    pub kek_rotation_staging_bytes: usize,
}

#[derive(Debug, Default)]
struct SecretStoreMetrics {
    secret_scan_fill_level: AtomicUsize,
    reference_fill_level: AtomicUsize,
    in_memory_fill_level: AtomicUsize,
    rotation_fill_level: AtomicUsize,
    kek_rotation_staging_fill_level: AtomicUsize,
    kek_rotation_staging_bytes: AtomicUsize,
}

impl SecretStoreMetrics {
    fn snapshot(&self) -> SecretStoreMetricsSnapshot {
        SecretStoreMetricsSnapshot {
            secret_scan_fill_level: self.secret_scan_fill_level.load(Ordering::Relaxed),
            reference_fill_level: self.reference_fill_level.load(Ordering::Relaxed),
            in_memory_fill_level: self.in_memory_fill_level.load(Ordering::Relaxed),
            rotation_fill_level: self.rotation_fill_level.load(Ordering::Relaxed),
            rotation_waiter_fill_level: 0,
            kek_rotation_staging_fill_level: self
                .kek_rotation_staging_fill_level
                .load(Ordering::Relaxed),
            kek_rotation_staging_bytes: self.kek_rotation_staging_bytes.load(Ordering::Relaxed),
        }
    }
}

struct KekRotationStagingGauge {
    metrics: Arc<SecretStoreMetrics>,
    entries: usize,
    bytes: usize,
}

impl KekRotationStagingGauge {
    fn new(metrics: Arc<SecretStoreMetrics>) -> Self {
        Self {
            metrics,
            entries: 0,
            bytes: 0,
        }
    }

    fn add(&mut self, bytes: usize) -> Result<(), SecretStoreError> {
        let (entries, bytes) = next_kek_rotation_staging_fill(self.entries, self.bytes, bytes)?;
        self.entries = entries;
        self.bytes = bytes;
        self.update_metrics();
        Ok(())
    }

    fn replace(&mut self, old_bytes: usize, new_bytes: usize) -> Result<(), SecretStoreError> {
        let bytes = self
            .bytes
            .checked_sub(old_bytes)
            .and_then(|bytes| bytes.checked_add(new_bytes))
            .filter(|bytes| *bytes <= MAX_KEK_ROTATION_STAGING_BYTES)
            .ok_or_else(kek_rotation_staging_exceeded)?;
        self.bytes = bytes;
        self.update_metrics();
        Ok(())
    }

    fn update_metrics(&self) {
        self.metrics
            .kek_rotation_staging_fill_level
            .store(self.entries, Ordering::Relaxed);
        self.metrics
            .kek_rotation_staging_bytes
            .store(self.bytes, Ordering::Relaxed);
    }
}

impl Drop for KekRotationStagingGauge {
    fn drop(&mut self) {
        self.metrics
            .kek_rotation_staging_fill_level
            .store(0, Ordering::Relaxed);
        self.metrics
            .kek_rotation_staging_bytes
            .store(0, Ordering::Relaxed);
    }
}

fn next_kek_rotation_staging_fill(
    entries: usize,
    bytes: usize,
    next_bytes: usize,
) -> Result<(usize, usize), SecretStoreError> {
    let next_entries = entries
        .checked_add(1)
        .ok_or_else(kek_rotation_staging_exceeded)?;
    let next_bytes = bytes
        .checked_add(next_bytes)
        .ok_or_else(kek_rotation_staging_exceeded)?;
    if next_entries > MAX_KEK_ROTATION_STAGED_ENTRIES || next_bytes > MAX_KEK_ROTATION_STAGING_BYTES
    {
        return Err(kek_rotation_staging_exceeded());
    }
    Ok((next_entries, next_bytes))
}

fn kek_rotation_staging_exceeded() -> SecretStoreError {
    SecretStoreError::capacity_exceeded(format!(
        "KEK rotation staging limit reached (maximum {MAX_KEK_ROTATION_STAGED_ENTRIES} entries and {MAX_KEK_ROTATION_STAGING_BYTES} serialized bytes)"
    ))
}

/// Errors produced by the secret store.
#[derive(Debug, Error)]
pub enum SecretStoreError {
    #[error(
        "[{code}] secret.not_found: secret '{name}' does not exist. Next steps: verify the secret name or run CREATE SECRET to define it."
    )]
    NotFound { code: ErrorCode, name: String },

    #[error(
        "[{code}] secret.already_exists: secret '{name}' already exists. Next steps: choose a distinct secret name or run ALTER SECRET to modify the existing secret."
    )]
    AlreadyExists { code: ErrorCode, name: String },

    #[error("[{code}] secret.encryption_failed: {message}")]
    EncryptionFailed { code: ErrorCode, message: String },

    #[error("[{code}] secret.token_invalid: {message}")]
    TokenInvalid { code: ErrorCode, message: String },

    #[error("[{code}] secret.ddl_invalid: {message}")]
    DdlInvalid { code: ErrorCode, message: String },

    #[error("[{code}] secret.rotation_failed: {message}")]
    RotationFailed { code: ErrorCode, message: String },

    #[error(
        "[{code}] secret.in_use_by_source_or_sink: secret '{name}' is in use by sources/sinks [{references}]. Next steps: drop or alter referencing sources and sinks before dropping the secret."
    )]
    InUse {
        code: ErrorCode,
        name: String,
        references: String,
    },

    #[error(
        "[{code}] secret.capacity_exceeded: {message}. Next steps: remove unused secrets or references, then retry."
    )]
    CapacityExceeded { code: ErrorCode, message: String },

    #[error(
        "[{code}] secret.storage_unavailable: {message}. Next steps: verify catalog storage health and retry."
    )]
    Storage { code: ErrorCode, message: String },
}

#[derive(Debug, Error)]
pub enum SecretRotationOperationError {
    #[error(transparent)]
    Operation(#[from] OperationStoreError),
    #[error(transparent)]
    Secret(#[from] SecretStoreError),
}

/// Actor, scope, operation identity, and audit binding for one secret rotation.
pub struct SecretRotationOperationContext {
    pub actor_id: Option<u64>,
    pub scope: PolicyScope,
    pub operation_id: String,
    pub audit: SecurityAuditRecord,
}

impl SecretStoreError {
    pub fn not_found(name: impl Into<String>) -> Self {
        Self::NotFound {
            code: RS_2420,
            name: name.into(),
        }
    }

    pub fn already_exists(name: impl Into<String>) -> Self {
        Self::AlreadyExists {
            code: RS_2421,
            name: name.into(),
        }
    }

    pub fn encryption_failed(msg: impl Into<String>) -> Self {
        Self::EncryptionFailed {
            code: RS_2422,
            message: msg.into(),
        }
    }

    pub fn token_invalid(msg: impl Into<String>) -> Self {
        Self::TokenInvalid {
            code: RS_2423,
            message: msg.into(),
        }
    }

    pub fn ddl_invalid(msg: impl Into<String>) -> Self {
        Self::DdlInvalid {
            code: RS_2424,
            message: msg.into(),
        }
    }

    pub fn rotation_failed(msg: impl Into<String>) -> Self {
        Self::RotationFailed {
            code: RS_2425,
            message: msg.into(),
        }
    }

    pub fn in_use(name: impl Into<String>, references: impl Into<String>) -> Self {
        Self::InUse {
            code: RS_2426,
            name: name.into(),
            references: references.into(),
        }
    }

    fn capacity_exceeded(message: impl Into<String>) -> Self {
        Self::CapacityExceeded {
            code: RS_3601,
            message: message.into(),
        }
    }

    fn storage(message: impl Into<String>) -> Self {
        Self::Storage {
            code: rockstream_types::error_code::RS_0003,
            message: message.into(),
        }
    }
}

impl From<KekError> for SecretStoreError {
    fn from(err: KekError) -> Self {
        match err {
            KekError::EncryptionFailed { message, .. } => Self::encryption_failed(message),
            KekError::DecryptionFailed { message, .. } => Self::encryption_failed(message),
            KekError::ProviderError { message, .. } => Self::encryption_failed(message),
            KekError::InvalidKey { message, .. } => Self::encryption_failed(message),
        }
    }
}

fn serialize_worker_secret_payload(
    payload: &HashMap<String, String>,
) -> Result<Vec<u8>, SecretStoreError> {
    let unescaped_bytes = payload.iter().fold(0usize, |total, (key, value)| {
        total.saturating_add(key.len()).saturating_add(value.len())
    });
    if unescaped_bytes > MAX_WORKER_SECRET_TOKEN_PAYLOAD_BYTES {
        return Err(SecretStoreError::capacity_exceeded(format!(
            "secret payload exceeds {MAX_WORKER_SECRET_TOKEN_PAYLOAD_BYTES} serialized bytes"
        )));
    }

    let serialized = serde_json::to_vec(payload)
        .map_err(|_| SecretStoreError::encryption_failed("serialize failed"))?;
    if serialized.len() > MAX_WORKER_SECRET_TOKEN_PAYLOAD_BYTES {
        return Err(SecretStoreError::capacity_exceeded(format!(
            "secret payload exceeds {MAX_WORKER_SECRET_TOKEN_PAYLOAD_BYTES} serialized bytes"
        )));
    }
    Ok(serialized)
}

/// Metadata item returned when listing secrets (never contains secret values).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretListing {
    pub name: String,
    pub secret_type: SecretType,
    pub created_at: u64,
    pub updated_at: u64,
    pub version: u64,
    pub consumer_references: Vec<String>,
}

/// Construct the SlateDB binary key for a secret:
/// `0x01 0x0B namespace_id(16) secret_name(var)`
pub fn secret_key(namespace_id: u128, name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + 16 + name.len());
    key.extend_from_slice(&CATALOG_SECRETS_PREFIX);
    key.extend_from_slice(&namespace_id.to_be_bytes());
    key.extend_from_slice(name.as_bytes());
    key
}

fn security_audit_outbox_key(event_id: &str) -> Vec<u8> {
    [SECURITY_AUDIT_OUTBOX_PREFIX, event_id.as_bytes()].concat()
}

/// Construct the SlateDB prefix for all secrets in a namespace.
pub fn secrets_namespace_prefix(namespace_id: u128) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(2 + 16);
    prefix.extend_from_slice(&CATALOG_SECRETS_PREFIX);
    prefix.extend_from_slice(&namespace_id.to_be_bytes());
    prefix
}

/// SlateDB-backed secret storage manager.
pub struct SecretStore {
    db: Option<Arc<Db>>,
    kek_provider: Arc<RwLock<Arc<dyn KekProvider>>>,
    rotation_lock: Arc<AsyncRwLock<()>>,
    secret_waiter_gate: Arc<Semaphore>,
    audit_log: Option<Arc<FileAuditLog>>,
    security_audit_catalog: Option<Arc<dyn CatalogStore>>,
    management_operations: Option<ManagementOperationStore>,
    operation_deployment_id: Option<String>,
    security_audit_lock: tokio::sync::Mutex<()>,
    in_memory: Arc<RwLock<HashMap<(u128, String), EncryptedSecret>>>,
    references: Arc<RwLock<SecretReferences>>,
    reference_mutation_lock: tokio::sync::Mutex<()>,
    metrics: Arc<SecretStoreMetrics>,
    rotation_tx: watch::Sender<Option<SecretRotation>>,
}

impl SecretStore {
    /// Create a new `SecretStore`.
    pub fn new(db: Option<Arc<Db>>, kek_provider: Arc<dyn KekProvider>) -> Self {
        let (rotation_tx, _) = watch::channel(None);
        Self {
            db,
            kek_provider: Arc::new(RwLock::new(kek_provider)),
            rotation_lock: Arc::new(AsyncRwLock::new(())),
            secret_waiter_gate: Arc::new(Semaphore::new(MAX_SECRET_STORE_WAITERS)),
            audit_log: None,
            security_audit_catalog: None,
            management_operations: None,
            operation_deployment_id: None,
            security_audit_lock: tokio::sync::Mutex::new(()),
            in_memory: Arc::new(RwLock::new(HashMap::new())),
            references: Arc::new(RwLock::new(HashMap::new())),
            reference_mutation_lock: tokio::sync::Mutex::new(()),
            metrics: Arc::new(SecretStoreMetrics::default()),
            rotation_tx,
        }
    }

    /// Open a durable SlateDB-backed secret store. Storage failures are
    /// returned to the caller; this constructor never falls back to memory.
    pub async fn open_durable(
        path: impl Into<String>,
        object_store: Arc<dyn object_store::ObjectStore>,
        kek_provider: Arc<dyn KekProvider>,
    ) -> Result<Self, SecretStoreError> {
        let db = Db::builder(path.into(), object_store)
            .build()
            .await
            .map_err(|error| {
                SecretStoreError::storage(format!("open durable secret store: {error}"))
            })?;
        Ok(Self::new(Some(Arc::new(db)), kek_provider))
    }

    /// Set an optional audit log.
    pub fn with_audit_log(mut self, audit_log: Arc<FileAuditLog>) -> Self {
        self.audit_log = Some(audit_log);
        self
    }

    /// Require structured secret-rotation audit records in the durable catalog.
    pub fn with_security_audit_catalog(mut self, catalog: Arc<dyn CatalogStore>) -> Self {
        self.security_audit_catalog = Some(catalog);
        self
    }

    /// Attach the operation store and deployment identity used by secret-rotation retries.
    pub fn with_management_operation_store(
        mut self,
        operations: ManagementOperationStore,
        deployment_id: String,
    ) -> Self {
        self.management_operations = Some(operations);
        self.operation_deployment_id = Some(deployment_id);
        self
    }

    /// Flush durable secret-rotation outbox entries before serving requests.
    pub async fn flush_pending_security_audit_outbox(&self) -> Result<(), SecretStoreError> {
        let _guard = self.security_audit_lock.lock().await;
        self.flush_pending_security_audit_outbox_locked().await
    }

    async fn flush_pending_security_audit_outbox_locked(&self) -> Result<(), SecretStoreError> {
        let Some(db) = &self.db else {
            return Ok(());
        };
        let catalog = self.security_audit_catalog.as_ref().ok_or_else(|| {
            SecretStoreError::storage("durable security audit catalog is unavailable")
        })?;
        let mut entries = db
            .scan_prefix(SECURITY_AUDIT_OUTBOX_PREFIX, ..)
            .await
            .map_err(|error| SecretStoreError::storage(error.to_string()))?;
        while let Some(entry) = entries
            .next()
            .await
            .map_err(|error| SecretStoreError::storage(error.to_string()))?
        {
            let record: SecurityAuditRecord =
                serde_json::from_slice(&entry.value).map_err(|error| {
                    SecretStoreError::storage(format!("invalid audit outbox record: {error}"))
                })?;
            record.validate().map_err(|error| {
                SecretStoreError::storage(format!("invalid audit outbox record: {error:?}"))
            })?;
            Self::append_security_audit(catalog.as_ref(), &record).await?;
            let write = db
                .delete(&entry.key)
                .await
                .map_err(|error| SecretStoreError::storage(error.to_string()))?;
            write
                .await_durable()
                .await
                .map_err(|error| SecretStoreError::storage(error.to_string()))?;
        }
        Ok(())
    }

    async fn append_security_audit(
        catalog: &dyn CatalogStore,
        record: &SecurityAuditRecord,
    ) -> Result<(), SecretStoreError> {
        let transaction_id = rand::random::<u64>().max(1);
        for attempt in 0..rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS {
            catalog.refresh().await.map_err(|error| {
                rockstream_types::metrics::set_security_audit_degraded(true);
                SecretStoreError::storage(error.to_string())
            })?;
            let revision = catalog.get_revision().await.checked_add(1).ok_or_else(|| {
                rockstream_types::metrics::set_security_audit_degraded(true);
                SecretStoreError::storage("durable catalog revision exhausted")
            })?;
            let transaction = CatalogTxn::new(
                revision,
                transaction_id,
                vec![CatalogMutation::AppendSecurityAudit(record.clone())],
            )
            .map_err(|error| {
                rockstream_types::metrics::set_security_audit_degraded(true);
                SecretStoreError::storage(error.to_string())
            })?;
            match catalog.commit_txn(transaction).await {
                Ok(_) => {
                    rockstream_types::metrics::set_security_audit_degraded(false);
                    return Ok(());
                }
                Err(rockstream_storage::catalog::CatalogError::OptimisticConflict(_))
                    if attempt + 1
                        < rockstream_storage::catalog::SECURITY_AUDIT_APPEND_ATTEMPTS =>
                {
                    catalog.refresh().await.map_err(|error| {
                        rockstream_types::metrics::set_security_audit_degraded(true);
                        SecretStoreError::storage(error.to_string())
                    })?;
                    continue;
                }
                Err(error) => {
                    rockstream_types::metrics::set_security_audit_degraded(true);
                    return Err(SecretStoreError::storage(error.to_string()));
                }
            }
        }
        rockstream_types::metrics::set_security_audit_degraded(true);
        Err(SecretStoreError::storage(
            "durable security audit retry was exhausted",
        ))
    }

    fn record_audit(&self, actor: &str, action: &str, resource: &str, err_code: Option<ErrorCode>) {
        let mut event = AuditEvent::now(actor, action, resource);
        if let Some(ec) = err_code {
            event = event.with_error_code(ec.to_string());
        }
        if let Some(log) = &self.audit_log {
            let _ = log.append(&event);
        }
    }

    /// Get the current KEK provider.
    pub fn kek_provider(&self) -> Arc<dyn KekProvider> {
        self.kek_provider.read().clone()
    }

    /// Return fill levels for bounded secret-store state, scans, and rotation work.
    pub fn metrics(&self) -> SecretStoreMetricsSnapshot {
        let mut snapshot = self.metrics.snapshot();
        snapshot.rotation_waiter_fill_level =
            MAX_SECRET_STORE_WAITERS - self.secret_waiter_gate.available_permits();
        snapshot
    }

    fn admit_secret_waiter(&self) -> Result<OwnedSemaphorePermit, SecretStoreError> {
        self.secret_waiter_gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                SecretStoreError::capacity_exceeded(format!(
                    "secret rotation waiter limit reached (maximum {MAX_SECRET_STORE_WAITERS}); retry after active operations complete"
                ))
            })
    }

    /// Subscribe to the latest secret rotation notification.
    pub fn subscribe_rotation(&self) -> watch::Receiver<Option<SecretRotation>> {
        self.rotation_tx.subscribe()
    }

    /// Add a reference to a secret (e.g. from a source or sink).
    pub async fn add_reference(
        &self,
        namespace_id: u128,
        secret_name: &str,
        ref_name: &str,
    ) -> Result<(), SecretStoreError> {
        self.add_reference_if_absent(namespace_id, secret_name, ref_name)
            .await
            .map(|_| ())
    }

    /// Add a secret reference and report whether this call created it.
    pub async fn add_reference_if_absent(
        &self,
        namespace_id: u128,
        secret_name: &str,
        ref_name: &str,
    ) -> Result<bool, SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _reference_lock = self.reference_mutation_lock.lock().await;
        let rotation = self.rotation_lock.clone().read_owned().await;
        drop(_waiter);
        let secret_name = secret_name.trim();
        let ref_name = ref_name.trim();
        if ref_name.is_empty() {
            return Err(SecretStoreError::ddl_invalid(
                "secret reference name cannot be empty",
            ));
        }
        let key = (namespace_id, secret_name.to_string());
        let mut encrypted = self
            .get_encrypted_raw(namespace_id, secret_name)
            .await?
            .ok_or_else(|| SecretStoreError::not_found(secret_name))?;

        {
            let mut refs = self.references.write();
            let known_refs = refs.entry(key.clone()).or_default();
            known_refs.extend(encrypted.metadata.source_refs.iter().cloned());
            if encrypted
                .metadata
                .source_refs
                .iter()
                .any(|entry| entry == ref_name)
            {
                let total_references = refs.values().map(HashSet::len).sum();
                self.metrics
                    .reference_fill_level
                    .store(total_references, Ordering::Relaxed);
                return Ok(false);
            }
            encrypted.metadata.source_refs.sort();
            encrypted.metadata.source_refs.dedup();
            if encrypted.metadata.source_refs.len() >= MAX_SECRET_REFERENCES {
                return Err(SecretStoreError::capacity_exceeded(
                    "secret reference limit reached",
                ));
            }
            let total_references: usize = refs.values().map(HashSet::len).sum();
            if total_references >= MAX_TOTAL_SECRET_REFERENCES {
                return Err(SecretStoreError::capacity_exceeded(
                    "in-memory secret reference limit reached",
                ));
            }
        }

        encrypted.metadata.source_refs.push(ref_name.to_string());
        encrypted.metadata.source_refs.sort();
        self.put_encrypted_raw(namespace_id, secret_name, &encrypted, rotation)
            .await?;

        let mut refs = self.references.write();
        refs.entry(key).or_default().insert(ref_name.to_string());
        let total_references = refs.values().map(HashSet::len).sum();
        self.metrics
            .reference_fill_level
            .store(total_references, Ordering::Relaxed);
        Ok(true)
    }

    /// Remove a reference to a secret.
    pub async fn remove_reference(
        &self,
        namespace_id: u128,
        secret_name: &str,
        ref_name: &str,
    ) -> Result<(), SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _reference_lock = self.reference_mutation_lock.lock().await;
        let rotation = self.rotation_lock.clone().read_owned().await;
        drop(_waiter);
        let secret_name = secret_name.trim();
        let ref_name = ref_name.trim();
        let key = (namespace_id, secret_name.to_string());
        let mut encrypted = self.get_encrypted_raw(namespace_id, secret_name).await?;
        let mut persisted_refs = Vec::new();
        if let Some(encrypted) = encrypted.as_mut() {
            let old_len = encrypted.metadata.source_refs.len();
            encrypted
                .metadata
                .source_refs
                .retain(|entry| entry != ref_name);
            encrypted.metadata.source_refs.sort();
            encrypted.metadata.source_refs.dedup();
            persisted_refs = encrypted.metadata.source_refs.clone();
            if old_len != encrypted.metadata.source_refs.len() {
                self.put_encrypted_raw(namespace_id, secret_name, encrypted, rotation)
                    .await?;
            }
        }
        let mut refs = self.references.write();
        if persisted_refs.is_empty() {
            refs.remove(&key);
        } else {
            refs.insert(key, persisted_refs.into_iter().collect());
        }
        let total_references: usize = refs.values().map(HashSet::len).sum();
        self.metrics
            .reference_fill_level
            .store(total_references, Ordering::Relaxed);
        Ok(())
    }

    /// Get all references for a secret.
    pub async fn get_references(
        &self,
        namespace_id: u128,
        secret_name: &str,
    ) -> Result<Vec<String>, SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _reference_lock = self.reference_mutation_lock.lock().await;
        let _rotation = self.rotation_lock.read().await;
        drop(_waiter);
        let secret_name = secret_name.trim();
        let encrypted = self.get_encrypted_raw(namespace_id, secret_name).await?;
        let mut references = encrypted
            .map(|secret| secret.metadata.source_refs)
            .unwrap_or_default();
        if let Some(cached) = self
            .references
            .read()
            .get(&(namespace_id, secret_name.to_string()))
        {
            references.extend(cached.iter().cloned());
        }
        references.sort();
        references.dedup();
        Ok(references)
    }

    /// Synchronously check if a secret exists in memory.
    pub fn has_secret(&self, namespace_id: u128, secret_name: &str) -> bool {
        let map = self.in_memory.read();
        map.contains_key(&(namespace_id, secret_name.trim().to_string()))
    }

    /// Check whether a secret exists in memory or persistent catalog storage.
    pub async fn contains_secret(
        &self,
        namespace_id: u128,
        secret_name: &str,
    ) -> Result<bool, SecretStoreError> {
        Ok(self
            .get_encrypted_raw(namespace_id, secret_name.trim())
            .await?
            .is_some())
    }

    /// Synchronously get secret metadata if present in memory.
    pub fn get_secret_metadata_sync(
        &self,
        namespace_id: u128,
        secret_name: &str,
    ) -> Option<SecretMetadata> {
        let map = self.in_memory.read();
        map.get(&(namespace_id, secret_name.trim().to_string()))
            .map(|e| e.metadata.clone())
    }

    async fn get_encrypted_raw(
        &self,
        namespace_id: u128,
        name: &str,
    ) -> Result<Option<EncryptedSecret>, SecretStoreError> {
        let key = secret_key(namespace_id, name);
        if let Some(db) = &self.db {
            let bytes_opt = db
                .get(&key)
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?;
            if let Some(bytes) = bytes_opt {
                let encrypted: EncryptedSecret = serde_json::from_slice(&bytes)
                    .map_err(|e| SecretStoreError::storage(format!("deserialize failed: {e}")))?;
                return Ok(Some(encrypted));
            }
            Ok(None)
        } else {
            let map = self.in_memory.read();
            Ok(map.get(&(namespace_id, name.to_string())).cloned())
        }
    }

    async fn put_encrypted_raw(
        &self,
        namespace_id: u128,
        name: &str,
        encrypted: &EncryptedSecret,
        rotation: OwnedRwLockReadGuard<()>,
    ) -> Result<(), SecretStoreError> {
        let key = secret_key(namespace_id, name);
        let serialized = serde_json::to_vec(encrypted)
            .map_err(|e| SecretStoreError::storage(format!("serialize failed: {e}")))?;

        if let Some(db) = &self.db {
            let db = db.clone();
            // A cancelled writer must finish before rotation scans the catalog.
            tokio::spawn(async move {
                let _rotation = rotation;
                let write = db
                    .put(&key, &serialized)
                    .await
                    .map_err(|e| SecretStoreError::storage(e.to_string()))?;
                write
                    .await_durable()
                    .await
                    .map_err(|e| SecretStoreError::storage(e.to_string()))
            })
            .await
            .map_err(|e| SecretStoreError::storage(e.to_string()))??;
        } else {
            let mut map = self.in_memory.write();
            map.insert((namespace_id, name.to_string()), encrypted.clone());
            self.metrics
                .in_memory_fill_level
                .store(map.len(), Ordering::Relaxed);
        }
        Ok(())
    }

    async fn put_encrypted_raw_with_security_audit(
        &self,
        namespace_id: u128,
        name: &str,
        encrypted: &EncryptedSecret,
        audit: &SecurityAuditRecord,
        rotation: OwnedRwLockReadGuard<()>,
    ) -> Result<(), SecretStoreError> {
        let db = self.db.clone().ok_or_else(|| {
            SecretStoreError::storage("secret rotation audit requires durable secret storage")
        })?;
        let encrypted_bytes = serde_json::to_vec(encrypted)
            .map_err(|error| SecretStoreError::storage(format!("serialize secret: {error}")))?;
        let audit_bytes = serde_json::to_vec(audit).map_err(|error| {
            SecretStoreError::storage(format!("serialize audit record: {error}"))
        })?;
        let secret_key = secret_key(namespace_id, name);
        let audit_key = security_audit_outbox_key(&audit.event_id);
        let mut batch = WriteBatch::new();
        batch.put(&secret_key, &encrypted_bytes);
        batch.put(&audit_key, &audit_bytes);

        tokio::spawn(async move {
            let _rotation = rotation;
            let write = db
                .write(batch)
                .await
                .map_err(|error| SecretStoreError::storage(error.to_string()))?;
            write
                .await_durable()
                .await
                .map_err(|error| SecretStoreError::storage(error.to_string()))
        })
        .await
        .map_err(|error| SecretStoreError::storage(error.to_string()))??;
        Ok(())
    }

    async fn delete_raw(&self, namespace_id: u128, name: &str) -> Result<(), SecretStoreError> {
        let key = secret_key(namespace_id, name);
        if let Some(db) = &self.db {
            // Assert point delete (zero range deletions)
            let write = db
                .delete(&key)
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?;
            write
                .await_durable()
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?;
        }
        let mut map = self.in_memory.write();
        map.remove(&(namespace_id, name.to_string()));
        self.metrics
            .in_memory_fill_level
            .store(map.len(), Ordering::Relaxed);
        Ok(())
    }

    async fn count_namespace_secrets(&self, namespace_id: u128) -> Result<usize, SecretStoreError> {
        if let Some(db) = &self.db {
            let prefix = secrets_namespace_prefix(namespace_id);
            let mut iter = db
                .scan_prefix(&prefix, ..)
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?;
            let mut count = 0;
            while iter
                .next()
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?
                .is_some()
            {
                count += 1;
                self.metrics
                    .secret_scan_fill_level
                    .store(count, Ordering::Relaxed);
                if count >= MAX_SECRETS_PER_NAMESPACE {
                    break;
                }
            }
            Ok(count)
        } else {
            let map = self.in_memory.read();
            let count = map.keys().filter(|(ns, _)| *ns == namespace_id).count();
            self.metrics
                .secret_scan_fill_level
                .store(count, Ordering::Relaxed);
            Ok(count)
        }
    }

    /// Create a new secret with envelope encryption.
    pub async fn create_secret(
        &self,
        namespace_id: u128,
        name: &str,
        secret_type: SecretType,
        payload: HashMap<String, String>,
        actor: &str,
    ) -> Result<SecretMetadata, SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _reference_lock = self.reference_mutation_lock.lock().await;
        let rotation = self.rotation_lock.clone().read_owned().await;
        drop(_waiter);
        let trimmed_name = name.trim();
        if trimmed_name.is_empty() {
            return Err(SecretStoreError::ddl_invalid("secret name cannot be empty"));
        }
        drop(serialize_worker_secret_payload(&payload)?);

        if self
            .get_encrypted_raw(namespace_id, trimmed_name)
            .await?
            .is_some()
        {
            self.record_audit(actor, "secret.create_failed", trimmed_name, Some(RS_2421));
            return Err(SecretStoreError::already_exists(trimmed_name));
        }

        if self.count_namespace_secrets(namespace_id).await? >= MAX_SECRETS_PER_NAMESPACE {
            return Err(SecretStoreError::capacity_exceeded(
                "secret namespace limit reached",
            ));
        }
        if self.db.is_none() && self.in_memory.read().len() >= MAX_IN_MEMORY_SECRETS {
            return Err(SecretStoreError::capacity_exceeded(
                "in-memory secret limit reached",
            ));
        }

        let now = chrono::Utc::now().timestamp() as u64;
        let metadata = SecretMetadata {
            created_at: now,
            updated_at: now,
            version: 1,
            source_refs: Vec::new(),
        };

        let kek_provider = self.kek_provider();
        let encrypted = envelope_encrypt_secret(
            trimmed_name,
            secret_type,
            &payload,
            metadata.clone(),
            kek_provider.as_ref(),
        )
        .await?;

        self.put_encrypted_raw(namespace_id, trimmed_name, &encrypted, rotation)
            .await?;
        self.record_audit(actor, "secret.created", trimmed_name, None);

        Ok(metadata)
    }

    /// Alter an existing secret's payload, updating its version and timestamp.
    pub async fn alter_secret(
        &self,
        namespace_id: u128,
        name: &str,
        payload: HashMap<String, String>,
        actor: &str,
    ) -> Result<SecretMetadata, SecretStoreError> {
        self.alter_secret_inner(namespace_id, name, payload, actor, None, None)
            .await?
            .ok_or_else(|| {
                SecretStoreError::storage("secret rotation replay requires an operation")
            })
    }

    /// Alter a secret and durably audit the rotation before acknowledging it.
    pub async fn alter_secret_with_security_audit(
        &self,
        namespace_id: u128,
        name: &str,
        payload: HashMap<String, String>,
        actor: &str,
        audit: SecurityAuditRecord,
    ) -> Result<SecretMetadata, SecretStoreError> {
        self.alter_secret_inner(namespace_id, name, payload, actor, Some(audit), None)
            .await?
            .ok_or_else(|| {
                SecretStoreError::storage("secret rotation replay requires an operation")
            })
    }

    /// Apply or reconcile a secret rotation under its client-generated operation UUID.
    pub async fn alter_secret_with_operation(
        &self,
        namespace_id: u128,
        name: &str,
        payload: HashMap<String, String>,
        actor: &str,
        context: SecretRotationOperationContext,
    ) -> Result<OperationRecord, SecretRotationOperationError> {
        let SecretRotationOperationContext {
            actor_id,
            scope,
            operation_id,
            audit,
        } = context;
        let operations = self.management_operations.as_ref().ok_or_else(|| {
            SecretStoreError::storage("durable security operation store is unavailable")
        })?;
        let deployment_id = self.operation_deployment_id.as_ref().ok_or_else(|| {
            SecretStoreError::storage("security operation deployment identity is unavailable")
        })?;
        let canonical_payload = payload.iter().collect::<BTreeMap<_, _>>();
        let payload_digest = ManagementOperationStore::canonical_request_digest(
            rockstream_management_proto::PROTOCOL_VERSION as u16,
            &canonical_payload,
        )?;
        let request = SecretRotationOperationRequest {
            deployment_id: deployment_id.clone(),
            actor_id,
            scope,
            payload_digest,
        };
        let now_ms = chrono::Utc::now().timestamp_millis().max(1);
        let mut operation = operations
            .accept_idempotent(
                &operation_id,
                rockstream_management_proto::PROTOCOL_VERSION as u16,
                &request,
                operation_id.clone(),
                OperationKind::SecretRotation,
                now_ms,
            )
            .await?;

        match operation.status() {
            OperationStatus::Pending | OperationStatus::Waiting => {
                operation = match operations
                    .transition_if(
                        &operation_id,
                        operation.status(),
                        operation.phase(),
                        OperationUpdate {
                            status: OperationStatus::Running,
                            updated_at_ms: chrono::Utc::now().timestamp_millis().max(1),
                            progress: None,
                            phase: Some("rotating_secret".to_owned()),
                            error_code: None,
                            next_steps: Vec::new(),
                        },
                    )
                    .await
                {
                    Ok(operation) => operation,
                    Err(OperationStoreError::TransitionConflict(_)) => operations
                        .get(&operation_id)
                        .await?
                        .ok_or_else(|| OperationStoreError::NotFound(operation_id.clone()))?,
                    Err(error) => return Err(error.into()),
                };
            }
            OperationStatus::Running => {}
            OperationStatus::Succeeded | OperationStatus::Failed | OperationStatus::Cancelled => {
                return Ok(operation)
            }
        }

        if operation.status() != OperationStatus::Running {
            return Ok(operation);
        }
        if let Err(error) = self
            .alter_secret_inner(
                namespace_id,
                name,
                payload,
                actor,
                Some(audit),
                Some(&operation_id),
            )
            .await
        {
            if matches!(&error, SecretStoreError::Storage { .. }) {
                return Err(error.into());
            }
            let current = operations
                .get(&operation_id)
                .await?
                .ok_or_else(|| OperationStoreError::NotFound(operation_id.clone()))?;
            if current.status() != OperationStatus::Running {
                return Ok(current);
            }
            return operations
                .transition_if_with_result(
                    &operation_id,
                    OperationStatus::Running,
                    current.phase(),
                    OperationUpdate {
                        status: OperationStatus::Failed,
                        updated_at_ms: chrono::Utc::now().timestamp_millis().max(1),
                        progress: Some(100),
                        phase: Some("rotation_failed".to_owned()),
                        error_code: None,
                        next_steps: Vec::new(),
                    },
                    serde_json::json!({"error": error.to_string()}),
                )
                .await
                .map_err(Into::into);
        }

        let current = operations
            .get(&operation_id)
            .await?
            .ok_or_else(|| OperationStoreError::NotFound(operation_id.clone()))?;
        if current.status() != OperationStatus::Running {
            return Ok(current);
        }
        match operations
            .transition_if_with_result(
                &operation_id,
                OperationStatus::Running,
                current.phase(),
                OperationUpdate {
                    status: OperationStatus::Succeeded,
                    updated_at_ms: chrono::Utc::now().timestamp_millis().max(1),
                    progress: Some(100),
                    phase: Some("secret_rotation_committed".to_owned()),
                    error_code: None,
                    next_steps: Vec::new(),
                },
                serde_json::json!({"command_tag": "ALTER SECRET", "rows": 0}),
            )
            .await
        {
            Ok(operation) => Ok(operation),
            Err(OperationStoreError::TransitionConflict(_)) => operations
                .get(&operation_id)
                .await?
                .ok_or_else(|| OperationStoreError::NotFound(operation_id.clone()))
                .map_err(Into::into),
            Err(error) => Err(error.into()),
        }
    }

    async fn alter_secret_inner(
        &self,
        namespace_id: u128,
        name: &str,
        payload: HashMap<String, String>,
        actor: &str,
        mut audit: Option<SecurityAuditRecord>,
        operation_id: Option<&str>,
    ) -> Result<Option<SecretMetadata>, SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _reference_lock = self.reference_mutation_lock.lock().await;
        let _audit_lock = self.security_audit_lock.lock().await;
        if self.security_audit_catalog.is_some() && audit.is_none() {
            return Err(SecretStoreError::storage(
                "structured security audit is required for secret rotation",
            ));
        }
        if audit.is_some() {
            if self.db.is_none() {
                return Err(SecretStoreError::storage(
                    "secret rotation audit requires durable secret storage",
                ));
            }
            self.flush_pending_security_audit_outbox_locked().await?;
        }
        if let (Some(operation_id), Some(expected), Some(catalog)) = (
            operation_id,
            audit.as_ref(),
            self.security_audit_catalog.as_ref(),
        ) {
            if let Some(existing) = catalog
                .get_security_audit_record(&expected.event_id)
                .await
                .map_err(|error| SecretStoreError::storage(error.to_string()))?
            {
                if existing.action
                    == rockstream_types::authorization::SecurityAuditClass::SecretRotation
                    && existing.outcome
                        == rockstream_types::authorization::SecurityAuditOutcome::Success
                    && existing.operation_id
                        == rockstream_types::authorization::AuditField::Known(
                            operation_id.to_owned(),
                        )
                    && existing.target == expected.target
                    && existing.scope == expected.scope
                {
                    return Ok(None);
                }
                return Err(SecretStoreError::storage(
                    "secret rotation operation identifier is bound to a different audit event",
                ));
            }
        }
        drop(serialize_worker_secret_payload(&payload)?);
        let rotation = self.rotation_lock.clone().read_owned().await;
        drop(_waiter);
        let trimmed_name = name.trim();
        let existing = match self.get_encrypted_raw(namespace_id, trimmed_name).await? {
            Some(e) => e,
            None => {
                self.record_audit(actor, "secret.alter_failed", trimmed_name, Some(RS_2420));
                return Err(SecretStoreError::not_found(trimmed_name));
            }
        };

        let now = chrono::Utc::now().timestamp() as u64;
        let metadata = SecretMetadata {
            created_at: existing.metadata.created_at,
            updated_at: now,
            version: existing.metadata.version + 1,
            source_refs: existing.metadata.source_refs,
        };

        let kek_provider = self.kek_provider();
        let encrypted = envelope_encrypt_secret(
            trimmed_name,
            existing.secret_type,
            &payload,
            metadata.clone(),
            kek_provider.as_ref(),
        )
        .await?;

        if let Some(record) = &mut audit {
            record.before_state = rockstream_types::authorization::AuditField::Known(format!(
                "version={}",
                existing.metadata.version
            ));
            record.after_state = rockstream_types::authorization::AuditField::Known(format!(
                "version={}",
                metadata.version
            ));
            record.validate().map_err(|error| {
                SecretStoreError::storage(format!("invalid rotation audit: {error:?}"))
            })?;
            self.put_encrypted_raw_with_security_audit(
                namespace_id,
                trimmed_name,
                &encrypted,
                record,
                rotation,
            )
            .await?;
            let _ = self.rotation_tx.send(Some(SecretRotation {
                secret_name: trimmed_name.to_string(),
                version: metadata.version,
            }));
            self.flush_pending_security_audit_outbox_locked().await?;
        } else {
            self.put_encrypted_raw(namespace_id, trimmed_name, &encrypted, rotation)
                .await?;
        }
        self.record_audit(actor, "secret.altered", trimmed_name, None);
        if audit.is_none() {
            let _ = self.rotation_tx.send(Some(SecretRotation {
                secret_name: trimmed_name.to_string(),
                version: metadata.version,
            }));
        }
        self.metrics.rotation_fill_level.store(1, Ordering::Relaxed);
        self.record_audit(actor, "secret.rotated", trimmed_name, None);

        Ok(Some(metadata))
    }

    /// Drop a secret from the store using point delete (zero range deletions).
    pub async fn drop_secret(
        &self,
        namespace_id: u128,
        name: &str,
        actor: &str,
    ) -> Result<(), SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _reference_lock = self.reference_mutation_lock.lock().await;
        let _rotation = self.rotation_lock.clone().read_owned().await;
        drop(_waiter);
        let trimmed_name = name.trim();
        let encrypted = match self.get_encrypted_raw(namespace_id, trimmed_name).await? {
            Some(e) => e,
            None => {
                self.record_audit(actor, "secret.drop_failed", trimmed_name, Some(RS_2420));
                return Err(SecretStoreError::not_found(trimmed_name));
            }
        };

        let key = (namespace_id, trimmed_name.to_string());
        let mut refs = encrypted.metadata.source_refs;
        if let Some(cached) = self.references.read().get(&key) {
            refs.extend(cached.iter().cloned());
        }
        refs.sort();
        refs.dedup();
        if !refs.is_empty() {
            let ref_str = refs.join(", ");
            self.record_audit(actor, "secret.drop_failed", trimmed_name, Some(RS_2426));
            return Err(SecretStoreError::in_use(trimmed_name, ref_str));
        }

        self.delete_raw(namespace_id, trimmed_name).await?;
        self.references.write().remove(&key);
        let total_references = self.references.read().values().map(HashSet::len).sum();
        self.metrics
            .reference_fill_level
            .store(total_references, Ordering::Relaxed);
        self.record_audit(actor, "secret.dropped", trimmed_name, None);

        Ok(())
    }

    /// Get decrypted secret by name.
    pub async fn get_secret(
        &self,
        namespace_id: u128,
        name: &str,
    ) -> Result<Secret, SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let _rotation = self.rotation_lock.read().await;
        drop(_waiter);
        let trimmed_name = name.trim();
        let encrypted = match self.get_encrypted_raw(namespace_id, trimmed_name).await? {
            Some(e) => e,
            None => return Err(SecretStoreError::not_found(trimmed_name)),
        };

        let kek_provider = self.kek_provider();
        let secret = envelope_decrypt_secret(&encrypted, kek_provider.as_ref()).await?;
        Ok(secret)
    }

    /// Get metadata for a secret without decrypting the payload.
    pub async fn get_secret_metadata(
        &self,
        namespace_id: u128,
        name: &str,
    ) -> Result<SecretMetadata, SecretStoreError> {
        let trimmed_name = name.trim();
        let encrypted = match self.get_encrypted_raw(namespace_id, trimmed_name).await? {
            Some(e) => e,
            None => return Err(SecretStoreError::not_found(trimmed_name)),
        };
        Ok(encrypted.metadata)
    }

    /// List all secrets in a namespace (metadata only, values strictly masked/omitted).
    pub async fn list_secrets(
        &self,
        namespace_id: u128,
    ) -> Result<Vec<SecretListing>, SecretStoreError> {
        let mut listings = Vec::new();
        if let Some(db) = &self.db {
            let prefix = secrets_namespace_prefix(namespace_id);
            let mut iter = db
                .scan_prefix(&prefix, ..)
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?;
            while let Some(entry) = iter
                .next()
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?
            {
                if listings.len() >= MAX_SECRETS_PER_NAMESPACE {
                    return Err(SecretStoreError::capacity_exceeded(
                        "secret list scan limit reached",
                    ));
                }
                let encrypted: EncryptedSecret = serde_json::from_slice(&entry.value)
                    .map_err(|e| SecretStoreError::storage(format!("deserialize failed: {e}")))?;
                listings.push(SecretListing {
                    name: encrypted.name,
                    secret_type: encrypted.secret_type,
                    created_at: encrypted.metadata.created_at,
                    updated_at: encrypted.metadata.updated_at,
                    version: encrypted.metadata.version,
                    consumer_references: encrypted.metadata.source_refs,
                });
                self.metrics
                    .secret_scan_fill_level
                    .store(listings.len(), Ordering::Relaxed);
            }
        } else {
            let map = self.in_memory.read();
            for ((ns, _), enc) in map.iter() {
                if *ns == namespace_id {
                    if listings.len() >= MAX_SECRETS_PER_NAMESPACE {
                        return Err(SecretStoreError::capacity_exceeded(
                            "secret list scan limit reached",
                        ));
                    }
                    listings.push(SecretListing {
                        name: enc.name.clone(),
                        secret_type: enc.secret_type.clone(),
                        created_at: enc.metadata.created_at,
                        updated_at: enc.metadata.updated_at,
                        version: enc.metadata.version,
                        consumer_references: enc.metadata.source_refs.clone(),
                    });
                }
            }
            self.metrics
                .secret_scan_fill_level
                .store(listings.len(), Ordering::Relaxed);
        }

        listings.sort_by(|a, b| a.name.cmp(&b.name));
        for listing in &mut listings {
            listing.consumer_references.sort();
            listing.consumer_references.dedup();
        }
        Ok(listings)
    }

    /// Re-wrap all secrets with a new KEK provider (dynamic rotation).
    /// Retain both providers until this succeeds durably; after an interruption,
    /// reopen with `RetainedKekProvider` and retry with the replacement provider.
    pub async fn rotate_kek(
        &self,
        new_kek_provider: Arc<dyn KekProvider>,
        actor: &str,
    ) -> Result<usize, SecretStoreError> {
        let _waiter = self.admit_secret_waiter()?;
        let rotation = self.rotation_lock.clone().write_owned().await;
        drop(_waiter);
        if self.db.is_some() {
            self.flush_pending_security_audit_outbox_locked().await?;
        }
        let old_kek = self.kek_provider();
        let mut rotated_count = 0;

        if let Some(db) = &self.db {
            let mut batch = WriteBatch::new();
            let mut staging = KekRotationStagingGauge::new(self.metrics.clone());
            let prefix = CATALOG_SECRETS_PREFIX;
            let mut iter = db
                .scan_prefix(&prefix, ..)
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?;
            while let Some(entry) = iter
                .next()
                .await
                .map_err(|e| SecretStoreError::storage(e.to_string()))?
            {
                let encrypted: EncryptedSecret = serde_json::from_slice(&entry.value)
                    .map_err(|e| SecretStoreError::storage(format!("deserialize failed: {e}")))?;
                let rotated =
                    rotate_secret_kek(&encrypted, old_kek.as_ref(), new_kek_provider.as_ref())
                        .await?;
                let serialized = serde_json::to_vec(&rotated)
                    .map_err(|e| SecretStoreError::storage(format!("serialize failed: {e}")))?;
                staging.add(serialized.len())?;
                batch.put(&entry.key, &serialized);
                rotated_count += 1;
                self.metrics
                    .secret_scan_fill_level
                    .store(rotated_count, Ordering::Relaxed);
            }
            let audit_catalog = self.security_audit_catalog.clone().ok_or_else(|| {
                SecretStoreError::storage("durable security audit catalog is unavailable")
            })?;
            let timestamp_ms = chrono::Utc::now()
                .timestamp_millis()
                .try_into()
                .map_err(|_| SecretStoreError::storage("system clock is before the Unix epoch"))?;
            let audit_record = SecurityAuditRecord {
                format_version: SECURITY_AUDIT_FORMAT_VERSION,
                event_id: uuid::Uuid::new_v4().to_string(),
                timestamp_ms,
                actor: AuditIdentity::Unverified(actor.to_owned()),
                target: AuditField::Known("cluster_kek".to_owned()),
                scope: AuditField::Known("cluster".to_owned()),
                action: SecurityAuditClass::SecretRotation,
                outcome: SecurityAuditOutcome::Success,
                correlation: AuditCorrelation::NotApplicable,
                operation_id: AuditField::Unknown,
                policy_revision: AuditField::Unknown,
                before_state: AuditField::Unknown,
                after_state: AuditField::Known(format!("rewrapped_envelopes={rotated_count}")),
            };
            audit_record.validate().map_err(|error| {
                SecretStoreError::storage(format!("invalid KEK rotation audit: {error:?}"))
            })?;
            let audit_key = security_audit_outbox_key(&audit_record.event_id);
            let audit_bytes = serde_json::to_vec(&audit_record)
                .map_err(|error| SecretStoreError::storage(error.to_string()))?;
            staging.add(audit_bytes.len())?;
            batch.put(&audit_key, &audit_bytes);

            let db = db.clone();
            let provider = self.kek_provider.clone();
            let audit_log = self.audit_log.clone();
            let event = AuditEvent::now(actor, "secret.rotated", "cluster_kek");
            // Cancellation must not separate rewrapping, provider switch, and audit commit.
            return tokio::spawn(async move {
                let _staging = staging;
                let _rotation = rotation;
                *provider.write() =
                    Arc::new(RetainedKekProvider::new(old_kek, new_kek_provider.clone()));
                let write = db
                    .write(batch)
                    .await
                    .map_err(|e| SecretStoreError::storage(e.to_string()))?;
                write
                    .await_durable()
                    .await
                    .map_err(|e| SecretStoreError::storage(e.to_string()))?;
                Self::append_security_audit(audit_catalog.as_ref(), &audit_record).await?;
                let write = db
                    .delete(&audit_key)
                    .await
                    .map_err(|e| SecretStoreError::storage(e.to_string()))?;
                write
                    .await_durable()
                    .await
                    .map_err(|e| SecretStoreError::storage(e.to_string()))?;
                *provider.write() = new_kek_provider;
                if let Some(log) = audit_log {
                    let _ = log.append(&event);
                }
                Ok(rotated_count)
            })
            .await
            .map_err(|e| SecretStoreError::rotation_failed(e.to_string()))?;
        } else {
            let mut staging = KekRotationStagingGauge::new(self.metrics.clone());
            let mut entries: Vec<_> = {
                let map = self.in_memory.read();
                let mut entries = Vec::with_capacity(map.len());
                for (key, encrypted) in map.iter() {
                    let serialized = serde_json::to_vec(encrypted).map_err(|error| {
                        SecretStoreError::storage(format!("serialize failed: {error}"))
                    })?;
                    staging.add(serialized.len())?;
                    entries.push((key.clone(), encrypted.clone(), serialized.len()));
                }
                entries
            };
            for (_, encrypted, staged_bytes) in &mut entries {
                let rotated =
                    rotate_secret_kek(encrypted, old_kek.as_ref(), new_kek_provider.as_ref())
                        .await?;
                let serialized = serde_json::to_vec(&rotated).map_err(|error| {
                    SecretStoreError::storage(format!("serialize failed: {error}"))
                })?;
                staging.replace(*staged_bytes, serialized.len())?;
                *encrypted = rotated;
                *staged_bytes = serialized.len();
                rotated_count += 1;
                self.metrics
                    .secret_scan_fill_level
                    .store(rotated_count, Ordering::Relaxed);
            }
            *self.in_memory.write() = entries
                .into_iter()
                .map(|(key, encrypted, _)| (key, encrypted))
                .collect();
        }

        *self.kek_provider.write() = new_kek_provider;
        self.record_audit(actor, "secret.rotated", "cluster_kek", None);

        Ok(rotated_count)
    }

    /// Issue a short-lived secret token encrypted for a worker node identity.
    pub async fn issue_worker_token(
        &self,
        namespace_id: u128,
        workload_id: rockstream_types::ids::WorkloadId,
        secret_name: &str,
        worker_identity: &str,
        ttl_secs: u64,
        actor: &str,
    ) -> Result<SecretToken, SecretStoreError> {
        if workload_id.0 == 0 {
            return Err(SecretStoreError::TokenInvalid {
                code: RS_2423,
                message: "worker token requires a valid workload identity".to_owned(),
            });
        }
        let secret = self.get_secret(namespace_id, secret_name).await?;

        let node_key = SecretToken::workload_key(worker_identity, workload_id);

        let serialized_payload = serialize_worker_secret_payload(&secret.payload)?;

        let (encrypted_payload, nonce) =
            crate::kek::encrypt_aes_256_gcm(&node_key, &serialized_payload)?;

        let now = chrono::Utc::now().timestamp() as u64;
        let token_id = uuid::Uuid::new_v4().to_string();

        let token = SecretToken {
            format_version: SecretToken::FORMAT_VERSION,
            token_id,
            workload_id,
            secret_name: secret_name.to_string(),
            secret_type: secret.secret_type,
            worker_identity: worker_identity.to_string(),
            encrypted_payload,
            nonce,
            issued_at: now,
            expires_at: now + ttl_secs.min(MAX_WORKER_SECRET_TOKEN_TTL_SECS),
        };

        self.record_audit(
            actor,
            "secret.token_issued",
            &format!("{secret_name}:{worker_identity}"),
            None,
        );

        Ok(token)
    }
}

#[cfg(test)]
mod rotation_capacity_tests {
    use super::*;
    use crate::kek::EnvKekProvider;

    #[test]
    fn kek_rotation_staging_accepts_exact_limits_and_rejects_overflow() {
        assert_eq!(
            next_kek_rotation_staging_fill(
                MAX_KEK_ROTATION_STAGED_ENTRIES - 1,
                MAX_KEK_ROTATION_STAGING_BYTES - 1,
                1,
            )
            .unwrap(),
            (
                MAX_KEK_ROTATION_STAGED_ENTRIES,
                MAX_KEK_ROTATION_STAGING_BYTES
            )
        );
        let error = next_kek_rotation_staging_fill(
            MAX_KEK_ROTATION_STAGED_ENTRIES,
            MAX_KEK_ROTATION_STAGING_BYTES,
            1,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "[RS-3601] secret.capacity_exceeded: KEK rotation staging limit reached (maximum 1000000 entries and 67108864 serialized bytes). Next steps: remove unused secrets or references, then retry."
        );
        for (entries, bytes, next_bytes) in [
            (MAX_KEK_ROTATION_STAGED_ENTRIES, 0, 0),
            (0, MAX_KEK_ROTATION_STAGING_BYTES, 1),
        ] {
            assert_eq!(
                next_kek_rotation_staging_fill(entries, bytes, next_bytes)
                    .unwrap_err()
                    .to_string(),
                "[RS-3601] secret.capacity_exceeded: KEK rotation staging limit reached (maximum 1000000 entries and 67108864 serialized bytes). Next steps: remove unused secrets or references, then retry."
            );
        }
    }

    #[tokio::test]
    async fn secret_rotation_waiter_overflow_reports_exact_error_and_fill() {
        let store = SecretStore::new(None, Arc::new(EnvKekProvider::new([1; 32])));
        let permits: Vec<_> = (0..MAX_SECRET_STORE_WAITERS)
            .map(|_| {
                store
                    .secret_waiter_gate
                    .clone()
                    .try_acquire_owned()
                    .unwrap()
            })
            .collect();
        assert_eq!(
            store.metrics().rotation_waiter_fill_level,
            MAX_SECRET_STORE_WAITERS
        );

        let error = store.get_secret(0, "missing").await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "[RS-3601] secret.capacity_exceeded: secret rotation waiter limit reached (maximum 64); retry after active operations complete. Next steps: remove unused secrets or references, then retry."
        );

        drop(permits);
        assert_eq!(store.metrics().rotation_waiter_fill_level, 0);
    }

    #[test]
    fn kek_rotation_staging_gauges_clear_after_drop() {
        let metrics = Arc::new(SecretStoreMetrics::default());
        {
            let mut staging = KekRotationStagingGauge::new(metrics.clone());
            staging.add(17).unwrap();
            assert_eq!(metrics.snapshot().kek_rotation_staging_fill_level, 1);
            assert_eq!(metrics.snapshot().kek_rotation_staging_bytes, 17);
        }
        assert_eq!(metrics.snapshot().kek_rotation_staging_fill_level, 0);
        assert_eq!(metrics.snapshot().kek_rotation_staging_bytes, 0);
    }
}
