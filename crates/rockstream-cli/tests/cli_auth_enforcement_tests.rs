//! v0.51.7 Slice 3 — CLI Auth Mode Routing & Fail-Closed Enforcement Tests.

use object_store::{memory::InMemory, path::Path as ObjectPath, ObjectStoreExt};
use rockstream_cli::{run_start, start_gateway, StartOptions};
use rockstream_gateway::catalog_stubs::CatalogStubs;
use rockstream_storage::ShardDb;
use rockstream_types::config::{NodeConfig, RockstreamConfig};
use rockstream_types::topology::{WorkerCapabilities, WorkerLocation};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

fn normalize_correlation_id(stderr: Vec<u8>) -> String {
    let stderr = String::from_utf8(stderr).unwrap();
    let marker = "(correlation_id=";
    let start = stderr.find(marker).unwrap() + marker.len();
    let end = start + stderr[start..].find(' ').unwrap();
    uuid::Uuid::parse_str(&stderr[start..end]).unwrap();
    stderr.replacen(&stderr[start..end], "<correlation_id>", 1)
}

fn test_options(storage: PathBuf, auth_mode: &str, listen: Option<String>) -> StartOptions {
    StartOptions {
        storage,
        role: "gateway".to_string(),
        control: None,
        auth_mode: auth_mode.to_string(),
        worker_location: WorkerLocation::default(),
        worker_capabilities: WorkerCapabilities::default(),
        config: RockstreamConfig::default(),
        node_config: None,
        metrics_addr: None,
        listen_addr: listen,
        raft_peers: None,
        raft_node_id: None,
        raft_bind: None,
        raft_bootstrap: false,
        daemon: false,
        worker_id: None,
        control_bind: None,
        control_shared_storage: None,
        query_time_shard_dirs: Vec::new(),
        shutdown_timeout_secs: None,
    }
}

#[test]
fn test_cli_invalid_auth_fails_startup() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = test_options(tmp.path().to_path_buf(), "invalid_super_auth", None);

    let res = run_start(&opts);
    assert!(res.is_err(), "Invalid --auth mode string must fail startup");
    let err = res.unwrap_err();
    assert_eq!(
        err.to_string(),
        "RS-0002 unknown auth mode `invalid_super_auth`\n  next steps: Pass a supported authentication mode: off, scram, oidc, or mtls."
    );
}

#[tokio::test]
async fn test_cli_md5_mode_fails_closed_before_storage_or_listener_start() {
    let tmp = tempfile::tempdir().unwrap();
    for (mode, detail, next_steps) in [(
        "md5",
        "MD5 is not a release authentication mode",
        "Use a release-supported authentication mode.",
    )] {
        let storage = tmp.path().join(mode);
        let opts = test_options(storage.clone(), mode, Some("127.0.0.1:0".to_string()));
        let err = start_gateway(&opts).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "RS-0002 authentication mode `{mode}` is unavailable: {detail}\n  next steps: {next_steps}"
            )
        );
        assert!(!storage.exists(), "{mode} created gateway storage");
    }
}

#[tokio::test]
async fn scram_mode_fails_closed_without_enabled_login() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = test_options(
        tmp.path().join("scram"),
        "scram",
        Some("127.0.0.1:0".to_string()),
    );
    let error = start_gateway(&opts).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "RS-0002 gateway startup rejected: SCRAM requires an available durable catalog with an enabled SCRAM login\n  next steps: Provision an enabled SCRAM login in the recovered durable catalog before starting the gateway."
    );
}

#[tokio::test]
async fn configured_oidc_auth_mode_cannot_be_disabled_by_start_options() {
    let tmp = tempfile::tempdir().unwrap();
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "oidc".to_string();
    let mut opts = test_options(
        tmp.path().join("gateway-storage"),
        "off",
        Some("127.0.0.1:0".to_string()),
    );
    opts.node_config = Some(node_config);

    let error = start_gateway(&opts)
        .await
        .expect_err("off must not mask configured OIDC");
    assert_eq!(
        error.to_string(),
        "RS-0002 OIDC requires auth.oidc_issuer, auth.oidc_audience, and auth.oidc_jwks_url\n  next steps: Configure the issuer, audience, and JWKS endpoint before starting the gateway."
    );
    assert!(!opts.storage.exists(), "failed startup created storage");
}

#[tokio::test]
async fn gateway_start_fails_closed_when_durable_catalog_recovery_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let shard_path = "gateway";
    let store = Arc::new(InMemory::new());
    let snapshot_path = ObjectPath::from("gateway/catalog/snapshots/00000000000000000000.snap");
    store
        .put(&snapshot_path, b"{".to_vec().into())
        .await
        .unwrap();

    let shard_db = Arc::new(
        ShardDb::builder(shard_path, store.clone())
            .build()
            .await
            .unwrap(),
    );
    let options = test_options(
        tmp.path().to_path_buf(),
        "off",
        Some("127.0.0.1:0".to_string()),
    );
    let error = rockstream_cli::start_gateway_with_shard_and_catalog(
        &options,
        shard_db,
        store.clone(),
        shard_path,
        Arc::new(CatalogStubs::new()),
    )
    .await
    .unwrap_err();

    let catalog_error = rockstream_storage::catalog::CatalogSnapshot::decode(b"{")
        .unwrap_err()
        .to_string();
    assert_eq!(
        error.to_string(),
        format!(
            "RS-0003 gateway durable catalog recovery failed: {catalog_error}\n  next steps: Check that the durable catalog is intact and storage is accessible."
        )
    );
}

#[tokio::test]
async fn configured_mtls_auth_mode_fails_closed_without_gateway_tls() {
    let tmp = tempfile::tempdir().unwrap();
    let storage = tmp.path().join("mtls");
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "mtls".to_string();
    let mut opts = test_options(storage.clone(), "off", Some("127.0.0.1:0".to_string()));
    opts.node_config = Some(node_config);

    let error = start_gateway(&opts)
        .await
        .expect_err("off must not mask configured mTLS");
    assert_eq!(
        error.to_string(),
        "RS-0002 mTLS requires gateway TLS certificate, key, and client CA paths\n  next steps: Configure gateway.tls.cert_path, key_path, and ca_cert_path."
    );
    assert!(
        !storage.exists(),
        "failed mTLS startup created gateway storage"
    );
}

#[test]
fn release_cli_rejects_mtls_without_client_ca_before_listening() {
    let tmp = tempfile::tempdir().unwrap();
    let pki = rockstream_test_support::pki::TestPki::generate();
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "mtls".to_string();
    node_config.gateway.tls.cert_path = Some(pki.gateway_cert_path);
    node_config.gateway.tls.key_path = Some(pki.gateway_key_path);
    let config_path = tmp.path().join("node.toml");
    let storage = tmp.path().join("storage");
    std::fs::write(&config_path, toml::to_string(&node_config).unwrap()).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_rockstream"))
        .args([
            "start",
            "--role",
            "gateway",
            "--storage",
            storage.to_str().unwrap(),
            "--listen",
            "not-an-address",
            "--auth",
            "mtls",
        ])
        .env("RUST_LOG", "off")
        .env_remove("ROCKSTREAM_CONFIG")
        .env("ROCKSTREAM_CONFIG", config_path)
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let detail = "mTLS requires gateway TLS certificate, key, and client CA paths";
    assert_eq!(
        normalize_correlation_id(output.stderr),
        format!(
            "[RS-0002] config.invalid: Configuration error (detail={detail}) (correlation_id=<correlation_id> context=detail={detail}) next_steps: Check configuration file and CLI flags.\n  next steps: Configure gateway.tls.cert_path, key_path, and ca_cert_path.\n"
        )
    );
    assert!(
        !storage.exists(),
        "missing client CA created gateway storage"
    );
}

#[tokio::test]
async fn configured_mtls_auth_mode_rejects_a_mismatched_key_before_listening() {
    let tmp = tempfile::tempdir().unwrap();
    let pki = rockstream_test_support::pki::TestPki::generate();
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "mtls".to_string();
    node_config.gateway.tls.cert_path = Some(pki.gateway_cert_path);
    node_config.gateway.tls.key_path = Some(pki.cli_key_path);
    node_config.gateway.tls.ca_cert_path = Some(pki.ca_cert_path);
    let mut opts = test_options(
        tmp.path().join("mtls"),
        "mtls",
        Some("127.0.0.1:0".to_string()),
    );
    opts.node_config = Some(node_config);

    let error = start_gateway(&opts)
        .await
        .expect_err("mTLS startup must reject a key that does not match its certificate");
    assert_eq!(
        error.to_string(),
        "RS-0002 gateway mTLS configuration is invalid: [RS-2405] auth.tls_config_invalid: keys may not be consistent: KeyMismatch. next_steps: Verify the configured paths point to valid PEM-encoded certificate/key files readable by the gateway process.\n  next steps: Check the gateway certificate, key, and client CA files."
    );
}

#[tokio::test]
async fn release_cli_rejects_mismatched_mtls_key_before_listening() {
    let tmp = tempfile::tempdir().unwrap();
    let pki = rockstream_test_support::pki::TestPki::generate();
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "mtls".to_string();
    node_config.gateway.tls.cert_path = Some(pki.gateway_cert_path);
    node_config.gateway.tls.key_path = Some(pki.cli_key_path);
    node_config.gateway.tls.ca_cert_path = Some(pki.ca_cert_path);
    let config_path = tmp.path().join("node.toml");
    let storage = tmp.path().join("storage");
    std::fs::write(&config_path, toml::to_string(&node_config).unwrap()).unwrap();

    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_rockstream"));
    command
        .args([
            "start",
            "--role",
            "gateway",
            "--storage",
            storage.to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--auth",
            "mtls",
        ])
        .env("RUST_LOG", "off")
        .env_remove("ROCKSTREAM_CONFIG")
        .env("ROCKSTREAM_CONFIG", config_path)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().unwrap();
    let status = match tokio::time::timeout(std::time::Duration::from_secs(10), child.wait()).await
    {
        Ok(status) => status.unwrap(),
        Err(_) => {
            child.kill().await.unwrap();
            let output = child.wait_with_output().await.unwrap();
            panic!(
                "gateway did not reject the mismatched mTLS key before listening: stdout={}, stderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    };
    let output = child.wait_with_output().await.unwrap();
    assert_eq!(output.status, status);

    assert_eq!(output.status.code(), Some(1));
    assert!(
        output.stdout.is_empty(),
        "unexpected stdout: {}",
        String::from_utf8_lossy(&output.stdout[..output.stdout.len().min(500)])
    );
    let detail = "gateway mTLS configuration is invalid: [RS-2405] auth.tls_config_invalid: keys may not be consistent: KeyMismatch. next_steps: Verify the configured paths point to valid PEM-encoded certificate/key files readable by the gateway process.";
    assert_eq!(
        normalize_correlation_id(output.stderr),
        format!(
            "[RS-0002] config.invalid: Configuration error (detail={detail}) (correlation_id=<correlation_id> context=detail={detail}) next_steps: Check configuration file and CLI flags.\n  next steps: Check the gateway certificate, key, and client CA files.\n"
        )
    );
}

#[test]
fn oidc_missing_configuration_fails_before_storage_or_listener_start() {
    let tmp = tempfile::tempdir().unwrap();
    let storage = tmp.path().join("gateway-storage");
    let output = Command::new(env!("CARGO_BIN_EXE_rockstream"))
        .args([
            "start",
            "--role",
            "gateway",
            "--storage",
            storage.to_str().unwrap(),
            "--listen",
            "not-an-address",
            "--auth",
            "oidc",
        ])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    assert_eq!(
        normalize_correlation_id(output.stderr),
        "[RS-0002] config.invalid: Configuration error (detail=OIDC requires auth.oidc_issuer, auth.oidc_audience, and auth.oidc_jwks_url) (correlation_id=<correlation_id> context=detail=OIDC requires auth.oidc_issuer, auth.oidc_audience, and auth.oidc_jwks_url) next_steps: Check configuration file and CLI flags.\n  next steps: Configure the issuer, audience, and JWKS endpoint before starting the gateway.\n"
    );
    assert!(
        !storage.exists(),
        "Unavailable auth created gateway storage"
    );
}

#[test]
fn release_cli_rejects_whitespace_oidc_issuer_before_storage_or_listener_start() {
    let tmp = tempfile::tempdir().unwrap();
    let storage = tmp.path().join("gateway-storage");
    let config_path = tmp.path().join("node.toml");
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "oidc".to_string();
    node_config.auth.oidc_issuer = Some(" \t".to_string());
    node_config.auth.oidc_audience = Some("rockstream".to_string());
    node_config.auth.oidc_jwks_url = Some("https://issuer.example/jwks".to_string());
    node_config.gateway.tls.cert_path = Some(PathBuf::from("gateway.pem"));
    node_config.gateway.tls.key_path = Some(PathBuf::from("gateway-key.pem"));
    std::fs::write(&config_path, toml::to_string(&node_config).unwrap()).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_rockstream"))
        .args([
            "start",
            "--role",
            "gateway",
            "--storage",
            storage.to_str().unwrap(),
            "--listen",
            "not-an-address",
            "--auth",
            "oidc",
        ])
        .env_remove("ROCKSTREAM_CONFIG")
        .env("ROCKSTREAM_CONFIG", config_path)
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        normalize_correlation_id(output.stderr),
        "[RS-0002] config.invalid: Configuration error (detail=OIDC requires auth.oidc_issuer, auth.oidc_audience, and auth.oidc_jwks_url) (correlation_id=<correlation_id> context=detail=OIDC requires auth.oidc_issuer, auth.oidc_audience, and auth.oidc_jwks_url) next_steps: Check configuration file and CLI flags.\n  next steps: Configure the issuer, audience, and JWKS endpoint before starting the gateway.\n"
    );
    assert!(
        !storage.exists(),
        "invalid OIDC config created gateway storage"
    );
}

#[test]
fn test_startup_log_contains_auth_mode() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = test_options(tmp.path().to_path_buf(), "off", None);

    // Verify the only available auth mode passes startup validation in no-op mode.
    let outcome = run_start(&opts).unwrap();
    assert!(
        outcome.events_written >= 1,
        "Audit log should contain startup events"
    );
}

#[tokio::test]
async fn release_cli_rejects_expired_mtls_gateway_certificate_before_listening() {
    let tmp = tempfile::tempdir().unwrap();
    let pki = rockstream_test_support::pki::TestPki::generate();
    let mut node_config = NodeConfig::default();
    node_config.auth.mode = "mtls".to_string();
    node_config.gateway.tls.cert_path = Some(pki.expired_cert_path);
    node_config.gateway.tls.key_path = Some(pki.expired_key_path);
    node_config.gateway.tls.ca_cert_path = Some(pki.ca_cert_path);
    let config_path = tmp.path().join("node.toml");
    let storage = tmp.path().join("storage");
    std::fs::write(&config_path, toml::to_string(&node_config).unwrap()).unwrap();

    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_rockstream"));
    command
        .args([
            "start",
            "--role",
            "gateway",
            "--storage",
            storage.to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--auth",
            "mtls",
        ])
        .env("RUST_LOG", "off")
        .env_remove("ROCKSTREAM_CONFIG")
        .env("ROCKSTREAM_CONFIG", config_path)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().unwrap();
    let status = match tokio::time::timeout(std::time::Duration::from_secs(10), child.wait()).await
    {
        Ok(status) => status.unwrap(),
        Err(_) => {
            child.kill().await.unwrap();
            let output = child.wait_with_output().await.unwrap();
            panic!(
                "gateway did not reject the expired mTLS certificate before listening: stdout={}, stderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    };
    let output = child.wait_with_output().await.unwrap();
    assert_eq!(output.status, status);

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let detail = "gateway mTLS configuration is invalid: [RS-2405] auth.tls_config_invalid: server certificate is expired or not yet valid. next_steps: Verify the configured paths point to valid PEM-encoded certificate/key files readable by the gateway process.";
    assert_eq!(
        normalize_correlation_id(output.stderr),
        format!(
            "[RS-0002] config.invalid: Configuration error (detail={detail}) (correlation_id=<correlation_id> context=detail={detail}) next_steps: Check configuration file and CLI flags.\n  next steps: Check the gateway certificate, key, and client CA files.\n"
        )
    );
}
