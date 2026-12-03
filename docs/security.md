# RockStream Security Architecture & Internal mTLS (v0.55)

## Durable security audit history (v0.73)

The authenticated management gRPC method `ListSecurityAuditRecords` reads the
authoritative security audit catalog. It requires `security.audit.read`; the
Administrator preset grants cluster-wide history access. A grant can restrict
that permission to an `AuditRange` with inclusive `from_timestamp_ms` and
`to_timestamp_ms` bounds. Requests outside the caller's range are denied and
audited. The Operator preset does not grant audit or principal-management
access.

Set `page_size` to 1–100 (0 selects 50). Optional timestamp bounds filter the
90-day retained history. Each returned `records_json` entry is one
versioned `SecurityAuditRecord` JSON value. Use the opaque `next_page_token`
unchanged with the same timestamp bounds to continue; it follows the stable
`(timestamp_ms, event_id)` order. A changed range requires a new first-page
request. Pages also fit within the 1 MiB management response limit, so a page
can contain fewer records than requested. If a single record exceeds that
limit, the method returns `RESOURCE_EXHAUSTED` for that page.

The durable catalog retains at most 1 GiB of encoded audit records. When that
budget is full, required security writes fail instead of discarding events.
Monitor `security_audit_retained_records`, `security_audit_retained_bytes`,
`security_audit_capacity_bytes`, and `security_audit_degraded` on the metrics
endpoint. History reads use the shared bounded management request gate and cap
each page at 100 records.

## Secrets and envelope encryption (v0.55.1)

`CREATE SECRET`, `ALTER SECRET`, `DROP SECRET`, and `SHOW SECRETS` store only
AES-256-GCM envelopes under `catalog/secrets/`. The control plane uses
`RS_SECRET_KEK` for wrapping keys; if it is unset or empty, secret operations
fail closed without a built-in local key. `SHOW SECRETS` returns the name, type,
creation/update times, version, and a JSON array of consuming source/sink names;
it never returns secret values.

Secret SQL is authorized through the durable principal policy. `CREATE SECRET`,
`ALTER SECRET`, and `DROP SECRET` require `secret.manage` for the selected
namespace and secret; `SHOW SECRETS` requires `secret.metadata.read` for the
namespace. The Administrator preset grants those secret administration actions
within its scope. The Operator preset grants none of them, and neither preset
grants `secret.use`. A gateway running without a durable authenticated policy
denies secret administration. Secret input remains write-only, and no SQL GET
returns an existing secret value.

Before each `ALTER SECRET`, set `rockstream.idempotency_key` to a canonical
client-generated UUID in the same SQL session. Reuse that UUID and the exact
request after a lost response; the durable operation binds it to the actor,
deployment, secret scope, and a digest of the submitted values. A changed request
under the same UUID is rejected. The authorized management `GetOperation` path
returns the safe operation result when it uses the same operation store; the
client-known UUID remains the SQL retry identity.

Applications can inject an `AwsKmsKekProvider::new(key_arn, region)` into a
`SecretStore` and supply that store through `ControlService::with_secret_store`.
Supplying an ARN alone does not select this provider in the default services.
The provider sends SigV4-signed KMS `Encrypt` and `Decrypt` requests with the
configured `KeyId` on both operations. The control-plane identity needs
`kms:Encrypt` and `kms:Decrypt` permission on that symmetric KMS key. DEKs are
generated locally; only their wrapping and unwrapping use KMS.

AWS credential discovery reuses the storage layer's refreshable credential
chain: environment credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
and optional `AWS_SESSION_TOKEN`), web identity, ECS task credentials, or EC2
instance credentials. Shared AWS profile files are not loaded. Applications
can supply another credential provider with `with_credentials`.
`with_endpoint` supports HTTPS KMS-compatible endpoints; plaintext HTTP is
restricted to numeric loopback addresses for local fixtures. Redirects are
disabled, requests time out after ten seconds, and failures return `RS-2422`
without request/response bodies or local encryption fallback.

**Compatibility:** envelopes created by the former ARN/region-derived local
placeholder are not KMS ciphertext and will fail to decrypt with this provider.
Any such data needs a controlled offline migration before upgrading. That
placeholder provided no KMS authorization boundary; this implementation never
falls back to decrypting its envelopes.

Local KMS protocol fixtures verify signed requests, denial, unavailability,
wrong-key handling, and env/KMS rewrapping. They do not qualify AWS enforcement.
The ignored `real_kms_enforces_key_and_principal_permissions` test requires a
scoped AWS fixture: `ROCKSTREAM_TEST_KMS_KEY_ARN`,
`ROCKSTREAM_TEST_KMS_WRONG_KEY_ARN` (a different usable key),
`ROCKSTREAM_TEST_KMS_REGION`, and a denied principal's
`ROCKSTREAM_TEST_KMS_DENIED_ACCESS_KEY_ID`,
`ROCKSTREAM_TEST_KMS_DENIED_SECRET_ACCESS_KEY`, and optional
`ROCKSTREAM_TEST_KMS_DENIED_SESSION_TOKEN`. The ordinary AWS credential chain
must identify an authorized principal. Run explicitly with
`cargo test -p rockstream-control --test aws_kms_tests real_kms_enforces_key_and_principal_permissions -- --ignored --exact`.

`SecretStore::rotate_kek` stages at most 1,000,000 catalog entries and 64 MiB
of serialized envelope and audit values in the pending rotation before
publishing one atomic SlateDB batch (or replacing the in-memory catalog).
Exceeding either limit returns `RS-3601` before publishing rewrapped secrets;
existing secret envelopes and the active provider remain unchanged. At most 64
callers may wait to enter rotation-protected secret operations; excess callers
receive `RS-3601` without waiting. The
`SecretStore::metrics()` snapshot exposes the current waiter, staging-entry,
and staging-byte fill levels. Secret reads and mutations wait for rotation;
once the batch is submitted, cancelling the caller does not cancel its commit.
Success waits for durable storage before retiring the store's old provider. A
provider or decode failure during staging leaves every stored envelope
unchanged.

With durable storage, rotation also requires the durable security audit
catalog. The rewrap batch carries a structured audit outbox record, and success
waits for that record to reach the catalog. The method's actor label is recorded
as unverified because this internal API does not establish authentication; it
has no client request identity, and its operation identity is recorded as
unknown. Pending outbox records are flushed before gateway listeners open.

Keep both KEKs available until rotation has returned success and the replacement
provider has been configured for restart. After an interruption or storage error,
the durable batch may contain either generation. Reopen the catalog using
`Arc::new(RetainedKekProvider::new(replacement.clone(), previous.clone()))` from
`rockstream_control::kek` as the `SecretStore::new` provider, then call
`rotate_kek(replacement, actor)` again. This also recovers mixed generations left
by older releases. The retained provider encrypts with its first provider and
tries both providers for decryption; it never writes key material to the catalog.
Only retire the previous key after successful recovery and durable rotation.
Use one shared `SecretStore` for a catalog; independent instances must not mutate
that catalog during rotation. The staged-entry and serialized-value limits
bound the catalog rotation batch.

Workers receive short-lived tokens over authenticated mTLS. Decrypted payloads
remain in worker process memory and are refreshed at the next epoch after an
`ALTER SECRET`; they are never written to worker storage.
The serialized JSON credential payload is limited to 1 MiB when secrets are
created, altered, or issued to workers. Each worker admits at most 1,024
workload/secret entries and 64 MiB of serialized payload across active and
pending tokens. The worker manager exposes item and byte fill through
`fill_level()` and `fill_bytes()`. Tokens over the per-token limit are rejected
before decryption; a cache-capacity rejection leaves the previously admitted
token unchanged, and every token still expires by its signed deadline.
The worker `/metrics` endpoint exposes aggregate `worker_secret_cache_entries`
and `worker_secret_cache_bytes` gauges without secret labels.

Connector SQL continues to accept `secret = '<name>'`; newly persisted source
and sink metadata uses the canonical `secret://<name>` reference. A role preset
does not imply secret use: authorization requires an explicit grant scoped to
the secret and consumer principal, and missing identity or durable policy
fails closed. Gateway source resolution reads the consumer's current durable
policy before decrypting the value. Legacy source records without a persisted
consumer identity are denied at resolution; an authorized migration route
remains to be qualified. The gateway refreshes this policy view at one-second
intervals, and a failed refresh rejects source credential resolution.

This document describes the security model, mutual TLS (mTLS) transport encryption, identity verification, and dynamic certificate rotation in RockStream.

For full assessor findings, verification records, and machine-readable audit metadata, see [Security Report](file:///Users/grove/projects/rockstream/docs/security-report.md) and [Security Assessment Metadata](file:///Users/grove/projects/rockstream/docs/security-assessment.json).


---

## Overview

### Gateway client authentication status

| Endpoint | Identity and mode | Requirement or rejection rule | Owner |
| --- | --- | --- | --- |
| PostgreSQL wire gateway | `off` (unauthenticated, loopback-only), SCRAM-SHA-256, RS256 OIDC, or client-certificate mTLS | `off` rejects non-loopback binds with RS-0002; use an authenticated mode for remote listeners. SCRAM needs an enabled login in the recovered principal store; OIDC needs issuer, audience, JWKS URL, and gateway TLS; mTLS needs gateway certificate, key, and client CA. MD5 is rejected. | [#301](https://github.com/trickle-labs/rockstream/issues/301), [#302](https://github.com/trickle-labs/rockstream/issues/302) |
| Control-worker registration and leases | Internal mTLS with a verified control or worker node identity | Valid leaf/key, trusted roots, required client authentication, and the durable control security catalog. | [#303](https://github.com/trickle-labs/rockstream/issues/303) |
| Worker-worker shuffle | Internal mTLS with a registered, healthy worker identity | Worker certificate must match its advertised ID; control must confirm current health and shard ownership. Plaintext is limited to explicit loopback development. | [#303](https://github.com/trickle-labs/rockstream/issues/303) |
| Gateway-to-control SQL delegation | Internal mTLS plus an RS256 actor assertion for authenticated gateway modes | Dedicated signing key, matching control public JWK, shared deployment ID, exact control audience, and a 60-second maximum assertion lifetime. | [#302](https://github.com/trickle-labs/rockstream/issues/302), [#303](https://github.com/trickle-labs/rockstream/issues/303) |
| Native management gRPC | mTLS CLI certificate mapped by SHA-256 fingerprint to an enabled principal | Recovered security catalog, enabled mTLS administrator, trusted client CA, and durable authentication audit. | [#302](https://github.com/trickle-labs/rockstream/issues/302), [#303](https://github.com/trickle-labs/rockstream/issues/303) |
| Local support and audit CLI | Unavailable without durable actor and scope enforcement | These local routes fail closed; use authenticated management support artifacts or pgwire audit reads. | [#306](https://github.com/trickle-labs/rockstream/issues/306) |

This matrix describes reachable implementation surfaces, not final v0.73 qualification. The assembled release evidence remains tracked by [#307](https://github.com/trickle-labs/rockstream/issues/307).

## Legacy role compatibility (v0.73)

The approved [v0.73 compatibility profile](implementation-plans/v0.73-authorization-policy.md#compatibility-mapping) maps only verified stored grants and preserves their original scope. It maps `Viewer` to `data.read`, `PipelineOwner` to that behavior plus the existing PipelineOwner operations, and `Admin` to both sets plus the existing Admin operations and same-scope cross-namespace access. The exact action list is in the profile; legacy `Admin` does not mean the modern `administrator` or `operator` preset.

The current `AclEntry` store is in-memory and has no catalog loader for historical ACL records. `CatalogRoleEntry` and the CLI `--identity-role` value do not establish authorization. No migration is claimed for a stored representation the current code cannot verify; the migration path and old-format rejection still need release qualification.

The gateway supports unauthenticated `off` only on numeric loopback listeners
for local development; any non-loopback bind fails with `RS-0002`. Use an
authenticated mode for remote clients. Other modes include SCRAM, RS256 OIDC
bearer authentication, and client-certificate mTLS. OIDC requires
`[auth].oidc_issuer`,
`[auth].oidc_audience`, `[auth].oidc_jwks_url`, and gateway TLS certificate
and key paths. Clients may supply the bearer token in the PostgreSQL password
response or the `Authorization` startup parameter; both require an encrypted
TLS connection. The gateway rejects an expired or not-yet-valid server leaf
certificate before opening the listener. OIDC also fetches and validates JWKS
before opening the listener and rejects requests when token verification fails.
The verified `(issuer, subject)`
must map to an enabled durable principal before the gateway creates an
application session. Gateway mTLS requires `gateway.tls.cert_path`, `key_path`,
and `ca_cert_path`; a CA-verified client certificate must map by SHA-256
fingerprint to an enabled durable principal. Its common name alone grants no
authority, and an unmapped certificate is rejected before application session
creation. Internal node mTLS described below remains a separate transport
boundary. SCRAM-SHA-256 requires a recovered durable principal store with an
enabled SCRAM login; startup rejects an unavailable or empty store. MD5 is not
a release authentication mode. Enabling these startup paths does not satisfy
the v0.73 ten-case release qualification gate by itself.

OIDC accepts RS256 tokens up to 16 KiB. The JWKS response is limited to 1 MiB
and 100 keys; cache entries expire within 60 seconds and honor a shorter issuer
cache lifetime. Fetches time out after 5 seconds and make at most one retry
after 250 milliseconds for transient transport, 429, or server errors. An
expired key is never used after a failed refresh. At most 64 requests per issuer
may wait for a refresh; further requests fail closed.

Service-only principals (`LoginMethod::Service`) do not log in interactively.
They may retain a consumer-scoped `SecretUse` grant for a background connector;
that grant does not provide user, data, support, or grant-management authority.
A user-delegated operation must also pass the acting user's current scoped
policy.

Each protected SQL operation on an established pgwire session checks current
grants. Revocation denies the affected operation without closing the session;
if the required denial audit cannot be persisted, the session is invalidated.

Active `SUBSCRIBE` streams recheck the caller's current read authorization at
one-second intervals before delivering pending or live rows. In durable
security mode, a revoked grant produces a durable denial audit and closes that
stream; if the required audit cannot be persisted, the session is invalidated.
Other principals' subscriptions continue independently.

Starting in **v0.55**, RockStream enforces mutual TLS (mTLS) with cryptographically verified node identity across all internal network transport boundaries:

The control-worker TCP listener used for registration, heartbeats, and shard leases requires internal mTLS and a durable security catalog for node-identity rejection audit. Control and embedded `all` roles must recover that catalog before opening the listener. Control, worker, and embedded `all` roles need a currently valid server leaf certificate, matching private key, trusted CA roots, and `client_auth_required = true`; invalid or incomplete TLS material, or an unavailable control security catalog, fails startup before the listener opens. Reload rejects an expired or not-yet-valid replacement and leaves the active acceptor in place.

For local development only, `--allow-insecure-internal-dev` explicitly permits plaintext control traffic when the control listener or worker target uses a literal loopback socket address. The option rejects non-loopback addresses and must not be used for production or release qualification.

Worker-to-worker shuffle uses separate `[worker].exchange_bind_addr` and
`[worker].exchange_advertise_addr` settings. A `worker` process requires both;
the listener binds before registration, and control receives only the advertised
address. Bind may use a wildcard socket, while the advertised address must be a
reachable non-wildcard `host:port`. Without internal mTLS, both addresses must
be numeric loopback addresses and startup also requires
`--allow-insecure-internal-dev`. Workers without a shuffle endpoint do not
advertise `shuffle_codec_v1`; embedded `all` may omit the endpoint for its
single local worker.

Authenticated worker registration requires protocol v3, which carries the current
shard-lease snapshot and durable audit acknowledgments. The shuffle listener
accepts only CA-verified worker certificates matching a currently healthy
registered worker. Before processing a frame, it also verifies that the
authenticated worker currently owns `src_shard` and that the target shard is
active locally. A frame for an unregistered exchange target is rejected instead
of acknowledged. Application-level identity and source-ownership denials are
correlated and durably audited through the authenticated worker-control stream;
the shuffle stream fails closed if that append is unavailable. TLS handshake
failures such as an expired certificate or wrong CA are not covered by this
application-level audit path. Workload deployment on CLI workers registers
bounded application exchange inlets in `ExchangeRegistry` and propagates
receiver credits/backpressure end-to-end back to upstream senders while
preserving internal mTLS, lease fencing, replay identity, and durable audit.

When a gateway connects to `--control`, its cross-process SQL data-plane client uses internal mTLS and presents a CA-verified `Gateway` node identity. For authenticated gateway configurations, each deploy, source-delta, workload-read, and operator-stats request carries a short-lived RS256 actor assertion. Version 2 claims include explicit `SecretUse` scopes for secret-backed sources in a deployment, limited to scopes the actor is authorized to use when the assertion is issued. Control retains those scopes with the workload; each worker secret refresh must match the retained allowance and the actor's current scoped policy. A later grant applies to a workload only after a fresh authorized deployment assertion includes that scope. The gateway signs assertions with the dedicated deployment-managed private key at `auth.actor_assertion_signing_key_path`; control verifies them with the matching RSA public JWK at `auth.actor_assertion_public_key_path`. Both nodes require the same `node.deployment_id`. The assertion audience is exactly `rockstream-control:<deployment_id>`, and its lifetime is 60 seconds. Control verifies the gateway certificate role, signature, deployment, request digest, action and scope, then checks the actor's current durable grants. Effective authority is the intersection of the asserted allowance and those current grants. Version 1 assertions remain valid for their original action and scope and carry no delegated secret-use scopes. Missing keys, invalid assertions, disabled actors, and revoked grants are rejected and audited before the data-plane request is dispatched. The signing key pair must be distinct from both gateway and internal TLS key pairs.

The explicit loopback plaintext development mode continues to permit bare data-plane messages for local development. It does not establish a verified node identity and cannot carry actor assertions; signed delegation requires internal mTLS. Worker secret-token requests name an active workload. Control verifies that the mTLS worker is assigned to it, derives the reference and namespace from durable source metadata, and rechecks both the source consumer's and delegated actor's current scoped `SecretUse` grants. Name-only legacy requests are rejected and audited. Versioned tokens are encrypted and cached per worker and workload; unsupported token formats are rejected. Tokens expire within 60 seconds and are reauthorized every 30 seconds while the workload is active. A denied refresh removes the cached token. Secret-rotation refreshes target only workloads that reference that secret; replacement tokens remain pending until the workload enters a later epoch. A worker processes one token resolution at a time. Release-process tests cover delegated actor-scope revocation and cache removal, plus PostgreSQL and Kafka credential rotation while work is pending. Those cases compare expected query rows and Kafka checkpoints through response-loss retry and process recovery. The full secret-reference, rotation, bounded-cache, and documentation matrix remains open under [#304](https://github.com/trickle-labs/rockstream/issues/304).

Configure the values in the node configuration file or with `ROCKSTREAM_NODE_DEPLOYMENT_ID`, `ROCKSTREAM_AUTH_ACTOR_ASSERTION_SIGNING_KEY_PATH` on the gateway, and `ROCKSTREAM_AUTH_ACTOR_ASSERTION_PUBLIC_KEY_PATH` on control. The public JWK must contain one RSA signing key with `kty=RSA`, `alg=RS256`, and `use=sig`; distribute it through the deployment's trusted configuration channel.

Worker shuffle and native management APIs are separate transport boundaries. A configured worker shuffle endpoint requires certificate, key, CA roots, and mutual TLS; plaintext requires the explicit `ExchangeService::with_insecure_internal_dev` opt-in and a literal loopback address. Shuffle clients verify the advertised worker ID against the peer certificate's `worker-<id>` DNS name. The server rejects non-worker and unregistered identities before reading frames, and rechecks current worker health, lifecycle state, and source-shard ownership for each authenticated frame. Application denials are durably audited through control. A denied gRPC call ends its RPC stream but does not close the underlying HTTP/2 connection; a wrong-node peer therefore remains unauthenticated and every call is rejected. Keep worker shuffle qualification blocked until release-process identity, audit-failure, connection, assignment, and rollover cases are demonstrated.

The native management API requires mTLS and a durable security catalog. Only certificates with a parsed `Cli` node identity are eligible for principal mapping; worker and control-node certificates are rejected and audited even when their fingerprints are listed as login methods. A verified CLI certificate is mapped by SHA-256 fingerprint to an enabled principal; the node role, CLI role flag, and headers do not grant application authority. Each RPC evaluates the principal's current persisted grants for the requested action and scope. A failed handshake, wrong-role certificate, or unmapped certificate establishes no management session. An authorization denial is audited and rejects that operation while preserving the authenticated session. Startup fails when the security catalog is unavailable or has no enabled administrator and mTLS principal. This implementation and its component tests do not constitute the assembled v0.73 qualification sign-off; missing release evidence remains blocking.

Management support artifacts require current `SupportGenerate` authority on the requested cluster or node scope. Downloads use an opaque UUID, require both artifact-download authority and current authority on the original scope, and are bound to the creating principal. Artifacts contain sanitized operational metadata only. Generation rejects artifacts over 10 MiB before storage; downloads reject oversized stored artifacts before buffering. Artifacts remain available for at most 10 minutes. The shared object store retains at most 2,048 artifacts and 100 MiB of payload per deployment; at either limit it rejects new generation and never evicts an unexpired artifact. The `support_artifact_retained_count`, `support_artifact_retained_bytes`, `support_artifact_capacity_count`, and `support_artifact_capacity_bytes` gauges report ledger-accounted fill and its configured limits. Each management-service instance admits one artifact generation at a time. A pre-admission busy response does not create an operation record; an admitted quota failure records a failed operation and audit. Both use gRPC `ResourceExhausted`. Backends without atomic conditional writes keep the management API available but disable support-artifact generation and download. Durable cleanup requires object-store prefix listing. Startup retries one storage-unavailable cleanup after one second, then fails closed before listeners open if recovery still fails. Expired and orphaned data is cleaned within 60 seconds when storage recovery succeeds.

The local CLI `support bundle`, `support diagnose`, `audit tail`, and `audit query` routes fail closed with `RS-2400` because they do not enforce the durable principal and scope policy. Use authenticated management support artifacts and authenticated pgwire `SHOW SECURITY AUDIT` for those protected reads.

Principals with cluster-scoped `principal.manage` may list durable principal metadata, service IDs, preset/scoped grants, and their effective action/scope pairs through the paginated Management API. Responses omit login credentials and verifier material.

An enabled principal must have at least one configured login method; an enabled grant-only identity is not a supported account state. A disabled principal may retain grants, but disabled principals cannot authenticate and authorization denies them, so those grants cannot be exercised until the principal is re-enabled with a valid login method.

`CreateServicePrincipal` requires current cluster-scoped `grant.manage` authority, the reviewed grantor revision, an unused caller-chosen principal ID, and a canonical client-generated UUID. It creates an enabled service-only principal with revision 1, no presets, and the requested scoped grants. The start audit binds the UUID to a request fingerprint; the catalog commits the principal, grant-change event, and completion event atomically. After a lost response, retry the same request with the same UUID. A reused UUID with different input is rejected. This RPC does not create the first administrator or provision interactive credentials.

`SetSecurityPrincipalGrants` replaces grants on an existing principal. It requires a canonical client-generated UUID, the target revision and grantor revision the caller reviewed, and current `grant.manage` authority. The UUID is the operation ID and is bound to the authenticated principal, deployment context, target, revisions, and requested grants. The catalog commits the grant change and its audit record atomically; the durable operation stores the complete safe result. Retry with the same UUID after a lost response, then use the authorized `GetOperation` RPC to reconcile. Do not retry as a new operation. Operation listings omit grant results; the original grantor or a current grant manager may read the result.

These mutations write catalog transaction format 3 to retain the client UUID in the durable grant audit. Older binaries that do not support format 3 reject an un-compacted transaction log explicitly; starting one against the updated store is not a supported rollback procedure. Validate a version-compatible backup/restore path before permitting rollback.

A grantor cannot add grants to its own principal. Catalog mutations also reject changes that would remove the last active administrator.

---

## Identity Verification & Certificate Schema

Every certificate in the cluster embeds a verified `NodeIdentity` encoded in the Common Name (CN) and Subject Alternative Name (SAN):

| Node Role | CN / SAN Schema | Description |
|---|---|---|
| **Control** | `control:<node-id>` | Control-plane leader/follower nodes |
| **Worker** | `worker:<worker-id>` | Stateful/stateless data execution nodes |
| **CLI** | `cli:<username>` | Administrative CLI operator sessions |

### Verification Invariants
- **Identity Enforcement**: During handshake, the receiver extracts the leaf certificate's CN/SAN. If a connecting node presents a valid certificate whose embedded role or ID does not match its advertised wire identity, the handshake is rejected immediately with error `RS-2412` (`IdentityMismatch`).
- **CA Chain Validation**: Every peer must chain to a configured CA root. Untrusted, malformed, or expired certificates are rejected with `RS-2411` (`UntrustedCa` / `ExpiredCert`).
- **Mandatory Authentication**: Unauthenticated/plaintext connections are refused with `RS-2410` (`InternalMtlsRequired`), except when the explicit loopback-only development option is enabled.
- **Role Permissions**: Node roles identify transport peers; they do not grant user or administrator permissions. Authenticated worker-ID claims are bound to the registered worker, and execution progress and fence checks are bound to the assigned shard. User-facing service operations still require the separate current actor policy.
- **Worker Connection Binding**: On authenticated mTLS connections, messages carrying a worker ID must match both the certificate and the registered connection. A mismatched node identity is durably recorded as `NodeIdentityRejection`, returns `RS-2412` during registration or `RS-2401` for a later forged worker-ID claim, and closes the connection without a protected effect. An action-level denial for a valid node, such as a write-fence rejection, leaves that connection available. Execution progress and write-fence checks also require the connection's worker to own the assigned shard or lease.

---

## Dynamic Certificate Rotation Under Load

RockStream features **zero-downtime in-flight certificate rotation** via `TlsCertificateReloader`.

### Key Capabilities
- **Zero Epoch Loss**: Dynamic reload does not drop existing active TCP connections or gRPC streaming channels.
- **Dual-Generation CA Trust**: During CA rollover windows, nodes accept certificates signed by both Generation N and Generation N+1 CAs.
- **Atomic Credential Swapping**: Active certificates and private keys are updated in memory without restarting any cluster daemon.

### Rotation Procedure

1. **Generate Generation 2 CA & Certificates**:
   ```bash
   # Generate new CA and leaf certificates for control, workers, and CLI
   openssl req -new -x509 -days 365 -key ca-v2.key -out ca-v2.crt
   ```

2. **Deploy Dual-CA Bundle to All Nodes**:
   Concatenate old and new CA certificates into `cluster-ca-bundle.pem` and distribute across the cluster.

3. **Reload Certificates In-Flight**:
   On Unix, send `SIGHUP` to a control process or a worker with a configured
   shuffle listener after replacing its certificate, key, and dual-CA bundle.
   The process reloads listener credentials without restarting; existing
   connections remain open. Embedded services can use
   `ControlServiceHandle::reload_tls`.

4. **Retire Old CA (Post-Grace Window)**:
   Once all nodes have transitioned to Generation 2 leaf certificates, remove Generation 1 CA from the trust bundle.

---

## Error Codes Reference

| Error Code | Identifier | Description | Resolution |
|---|---|---|---|
| `RS-2410` | `InternalMtlsRequired` | Connection attempted over plaintext or missing client certificate | Configure `--tls-cert-path`, `--tls-key-path`, and `--tls-ca-cert-path` |
| `RS-2411` | `InternalMtlsUntrusted` | Peer certificate expired, self-signed, or untrusted CA | Verify certificate validity and ensure CA root matches cluster CA |
| `RS-2412` | `InternalMtlsIdentityMismatch` | Peer advertised node ID does not match certificate CN | Ensure certificate CN matches the node's assigned identity |
| `RS-2413` | `InternalMtlsRoleUnauthorized` | Node role in certificate lacks permission for requested action | Verify node role in certificate (e.g. worker vs control vs cli) |

---

## Audit Trail

When configured, the control service writes mTLS and CLI identity events to a structured JSONL audit log:
- `security.internal_mtls_denied`: Handshake refusal with peer address, error code (`RS-2410`/`RS-2411`), and reason.
- `cli.authenticated`: Successful administrative connection with operator CN identity.
- `worker.registered`: Authenticated worker join with verified node identity.

Pre-authentication handshake and certificate-extraction failures record actor
`unknown`; the listener records only the observed peer address. A registration
whose requested worker ID conflicts with a CA-verified certificate records the
certificate identity as the actor and rejects the connection before topology
registration. If the required audit log is unavailable or an append fails, the
connection is rejected and the server reports the audit failure.

`SHOW SECURITY AUDIT` reads the authoritative durable catalog history, separate
from the JSONL operational audit log above. Retain records for 90 days under the
1 GiB deployment-wide cap; do not evict unexpired records to make room. If a
required append is full or unavailable, reject the related mutation and expose
degraded health. Stop admitting new authenticated sessions when their
authentication event cannot be stored, and close an existing session when its
required denial event cannot be stored.

Prometheus exports `security_audit_retained_records`,
`security_audit_retained_bytes`, and `security_audit_capacity_bytes` to show
retention fill. `security_audit_degraded` is 1 while required writes are
failing; health reports audit storage degradation without marking a ready
process unhealthy.

The worker audit transport allows at most 32 unacknowledged records per worker
process and waits up to 30 seconds for durable acknowledgement. A full,
unavailable, or timed-out transport rejects the related request. Prometheus
exports `security_audit_transport_pending` and
`security_audit_transport_capacity` to show the current waiter fill and limit.

Authenticated PGWire clients with the current `security.audit.read` permission
can read retained security records with `SHOW SECURITY AUDIT [FROM
<timestamp_ms>] [TO <timestamp_ms>] [AFTER <cursor>] [LIMIT <rows>]`. Time bounds
are inclusive epoch milliseconds. Rows are ordered by timestamp and event ID;
the cursor returned on each row is `<timestamp_ms>:<unpadded base64url UTF-8 event_id>`
and `AFTER` excludes that row. Pages default to 100 rows and are limited to 500.
The gateway checks the requested time-range grant on every page and durably
audits denials while preserving an authenticated session. The result includes
explicit verified, unverified, unknown, and not-applicable field states.
For bounded audit-only access, an `administrator` preset may be scoped to an
`AuditRange`; that grant permits only audit reads within the granted range.
Pages use live keyset ordering rather than a multi-request snapshot. Records
committed during pagination may appear when their key sorts after the cursor;
restart from the first page to include records that sort at or before it. If
the policy revision changes between authorization and page read, return a
retryable conflict without disclosing records. A client `CancelRequest` stops
an audit-page read with RS-2050 and leaves retained history unchanged.

## First administrator preprovisioning

Run trusted offline tooling while all RockStream processes for the deployment are stopped. Invoke `rockstream security preprovision-admin --storage <root> --layout <all|gateway> --principal-file <path> --operation-id <id> [--yes]`. The command accepts a JSON `SecurityPrincipal` with an enabled interactive cluster administrator; provide only verifier or public certificate identity material, never a plaintext password or private key. Select `--layout all` for an `all` role deployment, or `--layout gateway` for a `gateway` or `control` deployment. `--storage` must match the deployment's `start --storage` value, and `--operation-id` must be unique for the catalog and reused on retry. The command requires `--yes` in non-interactive use.

A control deployment that starts the native management API also needs an enabled cluster Administrator with an mTLS login method. The preprovision command accepts SCRAM- or OIDC-only administrators, but `ManagementService` initialization fails with `RS-2405` until the catalog contains an mTLS administrator. Keep processes stopped and use `security recover-admin` to replace the administrator's login-method set with one that includes mTLS before starting control.

The principal and its grant-change audit event commit together; the audit actor is `unknown` because bootstrap has no authenticated application session. The operation rejects a nonempty security catalog, and a retry verifies the committed principal and audit record. It is not a public network operation. Catalog mutations also reject removal, disablement, or downgrade of the last active administrator.

### Offline administrator credential recovery

If an existing administrator loses access to its login credentials, run trusted offline tooling with direct operator access to the durable deployment catalog while all RockStream processes are stopped. The current CLI accepts `rockstream security recover-admin --storage <root> --layout <all|gateway> --principal-id <id> --login-methods-file <path> --operation-id <id> [--yes]`. The file is a JSON array of replacement `LoginMethod` records; it contains verifier or public identity material, never a plaintext password. Reuse the same unique operation ID on retry. The CLI calls `DurableCatalogStore::recover_administrator_credentials`; the catalog increments the principal revision and commits the replacement login methods with an `AdminOperationCompletion` audit record in one transaction. Because this route runs offline, the audit actor is `unknown` and correlation is `not_applicable`.

Recovery only replaces login methods for an enabled principal that already has an interactive cluster Administrator grant. It preserves the principal identity and all grants; it cannot create a principal, promote a role, or self-grant authority. The caller must not expose or log credential material. If the administrator record is absent or the durable catalog cannot be recovered, this method fails closed; restore the trusted deployment state through the documented backup recovery process rather than creating an administrator through an online request.
