//! External-process credential provider (Egress requirement, module M3).
//!
//! Deployment-owned credential services run as independent processes and
//! serve the `EgressCredential` unary contract (`Describe` and `Read`) on a
//! node-local Unix-domain socket in an owner-only (0700) directory with the
//! socket accessible only by its owner (0600); host:port is rejected because
//! the protocol carries no caller authentication. A provider entry whose
//! backend is `"grpc"` points
//! [`GrpcProvider`] at that endpoint: publish prechecks call `Describe`
//! and the trusted egress path calls `Read`, receiving the secret value
//! together with the lease lifetime the service stamps. Every call is
//! bounded by `timeout_ms`; a connect failure, transport error, timeout
//! or service error fails the caller closed with `CREDENTIAL_UNAVAILABLE`
//! (a service `NOT_FOUND` on `Read` maps to [`Error::NotFound`], matching
//! the mock backend). The provider dials lazily on the first call and
//! drops a broken channel so a restarted service is reached again.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use adx_core::{Error, Result};
use adx_protocol::egress_credential::egress_credential_client::EgressCredentialClient;
use adx_protocol::egress_credential::{DescribeCredentialRequest, ReadCredentialRequest};
use adx_transport::endpoint::NodeEndpoint;
use tokio::sync::Mutex;
use tonic::transport::Channel;
use tonic::Code;

use crate::{
    BoxFuture, CredentialLease, CredentialProvider, CredentialRef, ProviderConfig, SecretMetadata,
};

/// Lower bound for one provider round trip, in milliseconds.
pub const MIN_PROVIDER_TIMEOUT_MS: u64 = 10;
/// Upper bound for one provider round trip, in milliseconds.
pub const MAX_PROVIDER_TIMEOUT_MS: u64 = 30_000;
/// Default provider round-trip timeout, in milliseconds.
pub const DEFAULT_PROVIDER_TIMEOUT_MS: u64 = 5_000;

/// A [`CredentialProvider`] backed by an independent credential-service
/// process over the `EgressCredential` gRPC contract.
pub struct GrpcProvider {
    endpoint: NodeEndpoint,
    timeout: Duration,
    channel: Mutex<Option<Channel>>,
}

impl std::fmt::Debug for GrpcProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GrpcProvider")
            .field("endpoint", &self.endpoint)
            .field("timeout_ms", &self.timeout.as_millis())
            .finish()
    }
}

impl GrpcProvider {
    /// Validate the configured endpoint and timeout. No connection is made
    /// until the first call, so an unreachable provider fails the probe or
    /// read that needs it rather than node startup.
    pub fn new(config: &ProviderConfig) -> Result<Self> {
        let endpoint = config.endpoint.as_deref().ok_or_else(|| {
            Error::Invalid("grpc credential provider requires an endpoint".into())
        })?;
        let endpoint = NodeEndpoint::parse(endpoint).map_err(|_| {
            Error::Invalid(
                "grpc credential provider endpoint must be a node-local Unix socket path in an owner-only directory"
                    .into(),
            )
        })?;
        if matches!(endpoint, NodeEndpoint::Tcp(_)) {
            return Err(Error::Invalid(
                "grpc credential provider endpoint must be a node-local Unix socket path; host:port is not allowed because the protocol has no caller authentication"
                    .into(),
            ));
        }
        if config.timeout_ms == 0
            || !(MIN_PROVIDER_TIMEOUT_MS..=MAX_PROVIDER_TIMEOUT_MS).contains(&config.timeout_ms)
        {
            return Err(Error::Invalid(format!(
                "grpc credential provider timeout_ms must be {MIN_PROVIDER_TIMEOUT_MS}..{MAX_PROVIDER_TIMEOUT_MS}"
            )));
        }
        Ok(Self {
            endpoint,
            timeout: Duration::from_millis(config.timeout_ms),
            channel: Mutex::new(None),
        })
    }

    async fn channel(&self) -> Result<Channel> {
        if let Some(channel) = self.channel.lock().await.clone() {
            return Ok(channel);
        }
        self.verify_endpoint()?;
        let channel = self.endpoint.connect(self.timeout).await.map_err(|error| {
            Error::Unavailable(format!(
                "CREDENTIAL_UNAVAILABLE: credential provider connect failed: {error}"
            ))
        })?;
        *self.channel.lock().await = Some(channel.clone());
        Ok(channel)
    }

    fn verify_endpoint(&self) -> Result<()> {
        let NodeEndpoint::Unix(path) = &self.endpoint else {
            return Err(Error::Invalid(
                "grpc credential provider endpoint must be a node-local Unix socket".into(),
            ));
        };
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};
        let directory = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        let directory_metadata = std::fs::symlink_metadata(directory).map_err(|error| {
            Error::Unavailable(format!(
                "CREDENTIAL_UNAVAILABLE: credential provider directory {}: {error}",
                directory.display()
            ))
        })?;
        if !directory_metadata.is_dir() || directory_metadata.permissions().mode() & 0o077 != 0 {
            return Err(Error::Unavailable(format!(
                "CREDENTIAL_UNAVAILABLE: credential provider directory {} must be accessible only by its owner (0700)",
                directory.display()
            )));
        }
        let socket_metadata = std::fs::symlink_metadata(&**path).map_err(|error| {
            Error::Unavailable(format!(
                "CREDENTIAL_UNAVAILABLE: credential provider socket {}: {error}",
                path.display()
            ))
        })?;
        if !socket_metadata.file_type().is_socket()
            || socket_metadata.permissions().mode() & 0o077 != 0
        {
            return Err(Error::Unavailable(format!(
                "CREDENTIAL_UNAVAILABLE: credential provider endpoint {} must be an owner-only Unix socket (0600)",
                path.display()
            )));
        }
        Ok(())
    }

    async fn drop_channel(&self) {
        *self.channel.lock().await = None;
    }

    async fn describe_inner(&self, reference: &CredentialRef) -> Result<SecretMetadata> {
        let channel = self.channel().await?;
        let mut client = EgressCredentialClient::new(channel);
        let response = client
            .describe(DescribeCredentialRequest {
                secret_id: reference.secret_id.clone(),
                version: reference.version.clone(),
            })
            .await
            .map_err(|status| rpc_error("describe", status))?;
        let metadata = response.into_inner();
        Ok(SecretMetadata {
            exists: metadata.exists,
            version_resolvable: metadata.version_resolvable,
            current_version: metadata.current_version,
            within_readable_scope: metadata.within_readable_scope,
        })
    }

    async fn read_inner(
        &self,
        reference: &CredentialRef,
        operation_id: &str,
    ) -> Result<CredentialLease> {
        let channel = self.channel().await?;
        let mut client = EgressCredentialClient::new(channel);
        let response = client
            .read(ReadCredentialRequest {
                secret_id: reference.secret_id.clone(),
                version: reference.version.clone(),
                operation_id: operation_id.to_owned(),
            })
            .await
            .map_err(|status| {
                if status.code() == Code::NotFound {
                    Error::NotFound
                } else {
                    rpc_error("read", status)
                }
            })?;
        let lease = response.into_inner();
        if lease.cache_until_unix_ms == 0 {
            return Err(Error::Unavailable(
                "CREDENTIAL_UNAVAILABLE: credential provider returned no cache lifetime".into(),
            ));
        }
        Ok(CredentialLease {
            value: lease.value,
            resolved_version: lease.resolved_version,
            cache_until: timestamp(UNIX_EPOCH, lease.cache_until_unix_ms, "cache_until_unix_ms")?,
            expires_at: lease
                .expires_at_unix_ms
                .filter(|millis| *millis > 0)
                .map(|millis| timestamp(UNIX_EPOCH, millis, "expires_at_unix_ms"))
                .transpose()?,
        })
    }

    async fn bounded<T>(
        &self,
        label: &str,
        call: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let result = tokio::time::timeout(self.timeout, call).await;
        match result {
            Ok(result) => result,
            Err(_) => {
                self.drop_channel().await;
                Err(Error::Unavailable(format!(
                    "CREDENTIAL_UNAVAILABLE: credential provider {label} timed out"
                )))
            }
        }
    }
}

fn timestamp(
    base: std::time::SystemTime,
    millis: u64,
    field: &str,
) -> Result<std::time::SystemTime> {
    base.checked_add(Duration::from_millis(millis))
        .ok_or_else(|| {
            Error::Unavailable(format!(
                "CREDENTIAL_UNAVAILABLE: credential provider returned out-of-range {field}"
            ))
        })
}

fn rpc_error(operation: &str, status: tonic::Status) -> Error {
    let message = status.message();
    if message.is_empty() {
        Error::Unavailable(format!(
            "CREDENTIAL_UNAVAILABLE: credential provider {operation} failed: {:?}",
            status.code()
        ))
    } else {
        Error::Unavailable(format!(
            "CREDENTIAL_UNAVAILABLE: credential provider {operation} failed: {:?}: {message}",
            status.code()
        ))
    }
}

impl CredentialProvider for GrpcProvider {
    fn describe<'a>(
        &'a self,
        reference: &'a CredentialRef,
    ) -> BoxFuture<'a, Result<SecretMetadata>> {
        Box::pin(async move {
            self.bounded("describe", self.describe_inner(reference))
                .await
        })
    }

    fn read<'a>(
        &'a self,
        reference: &'a CredentialRef,
        operation_id: &'a str,
    ) -> BoxFuture<'a, Result<CredentialLease>> {
        Box::pin(async move {
            self.bounded("read", self.read_inner(reference, operation_id))
                .await
        })
    }
}

/// Backend constructor for `"grpc"` providers.
pub fn grpc_backend(config: &ProviderConfig) -> Result<Arc<dyn CredentialProvider>> {
    Ok(Arc::new(GrpcProvider::new(config)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::SystemTime;

    use adx_core::access_control::CURRENT_VERSION;
    use adx_protocol::egress_credential::egress_credential_server::{
        EgressCredential, EgressCredentialServer,
    };
    use adx_protocol::egress_credential::{DescribeCredentialResponse, ReadCredentialResponse};
    use std::os::unix::fs::PermissionsExt;
    use tokio_stream::wrappers::UnixListenerStream;
    use tonic::{Request, Response, Status};

    use crate::{precheck, ProviderRegistry};

    #[derive(Clone)]
    enum Behavior {
        Normal,
        Missing,
        Silent,
        OverflowCache,
        OverflowExpiry,
    }

    struct TestService {
        behavior: Behavior,
        last_operation: Arc<Mutex<String>>,
        reads: Arc<AtomicU64>,
    }

    #[tonic::async_trait]
    impl EgressCredential for TestService {
        async fn describe(
            &self,
            request: Request<DescribeCredentialRequest>,
        ) -> std::result::Result<Response<DescribeCredentialResponse>, Status> {
            let request = request.into_inner();
            let response = match self.behavior {
                Behavior::Missing => DescribeCredentialResponse {
                    exists: false,
                    version_resolvable: false,
                    current_version: None,
                    within_readable_scope: false,
                },
                _ if request.secret_id == "sealed" => DescribeCredentialResponse {
                    exists: true,
                    version_resolvable: true,
                    current_version: Some("v2".into()),
                    within_readable_scope: false,
                },
                _ if request.version == "current" || request.version == "v2" => {
                    DescribeCredentialResponse {
                        exists: true,
                        version_resolvable: true,
                        current_version: Some("v2".into()),
                        within_readable_scope: true,
                    }
                }
                _ => DescribeCredentialResponse {
                    exists: true,
                    version_resolvable: false,
                    current_version: Some("v2".into()),
                    within_readable_scope: true,
                },
            };
            Ok(Response::new(response))
        }

        async fn read(
            &self,
            request: Request<ReadCredentialRequest>,
        ) -> std::result::Result<Response<ReadCredentialResponse>, Status> {
            if matches!(self.behavior, Behavior::Silent) {
                std::future::pending::<()>().await;
            }
            let request = request.into_inner();
            self.reads.fetch_add(1, Ordering::AcqRel);
            *self.last_operation.lock().await = request.operation_id.clone();
            match (self.behavior.clone(), request.secret_id.as_str()) {
                (Behavior::Missing, _) | (_, "missing") => Err(Status::not_found("absent")),
                (_, "sealed") => Err(Status::permission_denied("outside scope")),
                (_, "stale") => Err(Status::unavailable("version unavailable")),
                (Behavior::OverflowCache, _) => Ok(Response::new(ReadCredentialResponse {
                    value: b"token-1".to_vec(),
                    resolved_version: "v2".into(),
                    cache_until_unix_ms: u64::MAX,
                    expires_at_unix_ms: None,
                })),
                (Behavior::OverflowExpiry, _) => Ok(Response::new(ReadCredentialResponse {
                    value: b"token-1".to_vec(),
                    resolved_version: "v2".into(),
                    cache_until_unix_ms: 60_000,
                    expires_at_unix_ms: Some(u64::MAX),
                })),
                _ => {
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64;
                    Ok(Response::new(ReadCredentialResponse {
                        value: b"token-1".to_vec(),
                        resolved_version: "v2".into(),
                        cache_until_unix_ms: now + 60_000,
                        expires_at_unix_ms: Some(now + 120_000),
                    }))
                }
            }
        }
    }

    async fn spawn_service(
        behavior: Behavior,
    ) -> (
        String,
        tempfile::TempDir,
        Arc<Mutex<String>>,
        Arc<AtomicU64>,
    ) {
        let last_operation = Arc::new(Mutex::new(String::new()));
        let reads = Arc::new(AtomicU64::new(0));
        let service = EgressCredentialServer::new(TestService {
            behavior,
            last_operation: last_operation.clone(),
            reads: reads.clone(),
        });
        let directory = tempfile::tempdir().unwrap();
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = directory.path().join("credential.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let address = path.to_string_lossy().into_owned();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(UnixListenerStream::new(listener))
                .await;
        });
        (address, directory, last_operation, reads)
    }

    fn config(endpoint: &str, timeout_ms: u64) -> ProviderConfig {
        ProviderConfig {
            name: "external".into(),
            backend: "grpc".into(),
            endpoint: Some(endpoint.into()),
            timeout_ms,
            secrets: BTreeMap::new(),
        }
    }

    fn reference(secret_id: &str, version: &str) -> CredentialRef {
        CredentialRef {
            provider: "external".into(),
            secret_id: secret_id.into(),
            version: version.into(),
        }
    }

    #[test]
    fn configuration_requires_an_endpoint_and_bounded_timeout() {
        assert!(GrpcProvider::new(&config("127.0.0.1:50051", 500)).is_err());
        assert!(GrpcProvider::new(&config("http://127.0.0.1:50051", 500)).is_err());
        assert!(GrpcProvider::new(&config("/run/credential.sock", 500)).is_ok());
        assert!(GrpcProvider::new(&config("unix:///run/credential.sock", 500)).is_ok());
        let mut missing = config("/run/credential.sock", 500);
        missing.endpoint = None;
        assert!(GrpcProvider::new(&missing).is_err());
        assert!(GrpcProvider::new(&config("not-an-endpoint", 500)).is_err());
        assert!(GrpcProvider::new(&config("/run/credential.sock", 0)).is_err());
        assert!(GrpcProvider::new(&config("/run/credential.sock", 1)).is_err());
        assert!(GrpcProvider::new(&config("/run/credential.sock", u64::MAX)).is_err());
    }

    #[test]
    fn registry_assembles_the_builtin_grpc_backend() {
        let registry =
            ProviderRegistry::from_config(&[config("/run/credential.sock", 500)]).unwrap();
        assert!(registry.get("external").is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn describe_and_read_round_trip_over_an_independent_process() {
        let (address, _guard, last_operation, reads) = spawn_service(Behavior::Normal).await;
        let registry = ProviderRegistry::from_config(&[config(&address, 1_000)]).unwrap();
        let provider = registry.get("external").unwrap();

        let present = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap();
        assert!(present.exists && present.version_resolvable && present.within_readable_scope);
        assert_eq!(present.current_version.as_deref(), Some("v2"));
        assert!(precheck(&present).is_ok());

        let sealed = provider
            .describe(&reference("sealed", CURRENT_VERSION))
            .await
            .unwrap();
        assert!(sealed.exists && !sealed.within_readable_scope);
        assert!(precheck(&sealed).is_err());

        let stale = provider
            .describe(&reference("code-bot", "v1"))
            .await
            .unwrap();
        assert!(stale.exists && !stale.version_resolvable);
        assert!(precheck(&stale).is_err());

        // Describe never reads a value.
        assert_eq!(reads.load(Ordering::Acquire), 0);

        let lease = provider
            .read(&reference("code-bot", "v2"), "op-42")
            .await
            .unwrap();
        assert_eq!(lease.value, b"token-1");
        assert_eq!(lease.resolved_version, "v2");
        assert!(lease.cache_until > SystemTime::now());
        assert!(lease.expires_at.is_some());
        assert_eq!(reads.load(Ordering::Acquire), 1);
        assert_eq!(*last_operation.lock().await, "op-42");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn missing_secret_and_service_errors_map_to_closed_failures() {
        let (address, _guard, _, _) = spawn_service(Behavior::Normal).await;
        let provider = GrpcProvider::new(&config(&address, 1_000)).unwrap();

        let missing = provider
            .read(&reference("missing", CURRENT_VERSION), "op-1")
            .await
            .unwrap_err();
        assert!(matches!(missing, Error::NotFound), "{missing:?}");

        let sealed = provider
            .read(&reference("sealed", CURRENT_VERSION), "op-1")
            .await
            .unwrap_err();
        assert!(
            sealed.to_string().contains("CREDENTIAL_UNAVAILABLE")
                && sealed.to_string().contains("PermissionDenied"),
            "{sealed}"
        );

        let stale = provider
            .read(&reference("stale", CURRENT_VERSION), "op-1")
            .await
            .unwrap_err();
        assert!(
            stale.to_string().contains("CREDENTIAL_UNAVAILABLE")
                && stale.to_string().contains("Unavailable"),
            "{stale}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn describe_missing_metadata_does_not_fail_the_probe() {
        let (address, _guard, _, _) = spawn_service(Behavior::Missing).await;
        let provider = GrpcProvider::new(&config(&address, 1_000)).unwrap();
        let metadata = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap();
        assert!(!metadata.exists);
        assert!(precheck(&metadata).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unreachable_provider_fails_closed_at_call_time() {
        // Construction does not dial: an unreachable provider is accepted
        // at assembly and fails every call that needs it.
        let provider = GrpcProvider::new(&config("/run/adx/missing-credential.sock", 500)).unwrap();
        let error = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::Unavailable(_))
                && error.to_string().contains("CREDENTIAL_UNAVAILABLE"),
            "{error}"
        );
    }

    #[test]
    fn timestamp_overflow_fails_closed_with_credential_unavailable() {
        let near_max = UNIX_EPOCH
            .checked_add(Duration::from_secs(i64::MAX as u64))
            .expect("unix system time represents i64::MAX seconds");
        let error = timestamp(near_max, 1_000, "expires_at_unix_ms").unwrap_err();
        assert!(
            matches!(error, Error::Unavailable(_))
                && error.to_string().contains("CREDENTIAL_UNAVAILABLE"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extreme_lease_timestamps_never_panic() {
        for behavior in [Behavior::OverflowCache, Behavior::OverflowExpiry] {
            let (address, _guard, _, _) = spawn_service(behavior).await;
            let provider = GrpcProvider::new(&config(&address, 1_000)).unwrap();
            match provider
                .read(&reference("code-bot", CURRENT_VERSION), "op-1")
                .await
            {
                Ok(lease) => assert!(lease.cache_until > UNIX_EPOCH),
                Err(error) => assert!(
                    matches!(error, Error::Unavailable(_))
                        && error.to_string().contains("CREDENTIAL_UNAVAILABLE"),
                    "{error}"
                ),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_owner_only_socket_or_directory_is_rejected() {
        let (address, guard, _, _) = spawn_service(Behavior::Normal).await;
        let provider = GrpcProvider::new(&config(&address, 1_000)).unwrap();
        provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap();
        std::fs::set_permissions(&address, std::fs::Permissions::from_mode(0o644)).unwrap();
        let provider = GrpcProvider::new(&config(&address, 1_000)).unwrap();
        let error = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::Unavailable(_))
                && error.to_string().contains("CREDENTIAL_UNAVAILABLE"),
            "{error}"
        );
        std::fs::set_permissions(&address, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(guard.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let provider = GrpcProvider::new(&config(&address, 1_000)).unwrap();
        let error = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::Unavailable(_))
                && error.to_string().contains("CREDENTIAL_UNAVAILABLE"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn silent_provider_times_out_and_fails_closed() {
        let (address, _guard, _, _) = spawn_service(Behavior::Silent).await;
        let provider = GrpcProvider::new(&config(&address, 100)).unwrap();
        let error = provider
            .read(&reference("code-bot", CURRENT_VERSION), "op-1")
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::Unavailable(_)) && error.to_string().contains("timed out"),
            "{error}"
        );
    }
}
