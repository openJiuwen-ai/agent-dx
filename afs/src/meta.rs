//! afs-meta holds coarse authority for node sessions and OwnerFs root grants.
//!
//! `Meta` 是 gRPC/REST 共享的业务对象；`rpc::MetaRpc` 只转换协议并调用它。
//! 当前 Ping 不修改业务状态，所以没有为它引入 Mutex 或 actor。
//! 将来根归属/授权状态应在这里所属的领域模块实现，不能各在 REST 和 gRPC 存一份。
//! Meta 通过统一 Store 先持久化确定变化，再发布可见权威。
//! local-file、redis、etcd 与显式易失 memory 使用同一操作日志合同（`store::journal::MetaLog`）；
//! redis／etcd 只存日志与 checkpoint，Meta 仍是单进程。
//! 没有 store 时 RPC 必须失败关闭，避免把进程内判断误写成授权事实。
//! `Meta::with_store`、`with_store_and_test_peer_identity` 只供集成测试和单测装配；
//! 集成测试链接产品库时没有 `cfg(test)`，所以留在产品代码里。

pub mod dfs;
mod node_recovery;
pub mod owner_roots;
pub mod rest;
pub mod rpc;
mod rpc_metrics;
pub mod store;
mod watch;
use crate::{
    config::{Config, MetaStoreBackend, Role},
    runtime::{BoxError, Observability, Services, cancelled},
};
use std::{collections::HashMap, sync::Arc};
#[derive(Clone)]
pub struct Meta {
    pub id: String,
    pub observability: Observability,
    pub store: Option<Arc<dyn store::MetaStore>>,
    pub owner_roots: Arc<dyn owner_roots::OwnerRootAuthority>,
    pub dfs: Option<dfs::DfsService>,
    /// Test-only identity override for fixtures that do not run a TLS socket.
    /// Production startup leaves this empty and uses the connection identity.
    #[doc(hidden)]
    pub test_peer_nodes_by_der: Arc<HashMap<Vec<u8>, String>>,
    pub enforce_peer_identity: bool,
    /// How to connect to nodes, for the recovery enquiry made when Meta
    /// starts. The same transport identity Meta uses to serve.
    node_tls: Arc<afs_transport::grpc::TlsConfig>,
    watch_budget: Arc<watch::Budget>,
    management_nodes: Arc<std::sync::RwLock<HashMap<String, AdvertisedSession>>>,
}
struct AdvertisedSession {
    epoch: u64,
    id: String,
    management: Option<crate::management::NodeAdvertisement>,
}

impl Meta {
    pub fn new(id: String, observability: Observability) -> Self {
        Self {
            id,
            observability,
            store: None,
            owner_roots: Arc::new(owner_roots::MissingOwnerRootAuthority),
            dfs: None,
            watch_budget: watch::Budget::standard(),
            management_nodes: Default::default(),
            test_peer_nodes_by_der: Arc::new(HashMap::new()),
            enforce_peer_identity: false,
            node_tls: Arc::new(afs_transport::grpc::TlsConfig::Disabled),
        }
    }

    pub fn with_store(
        id: String,
        observability: Observability,
        store: Arc<dyn store::MetaStore>,
    ) -> Self {
        let owner_roots = Arc::new(owner_roots::StoreOwnerRootAuthority::new(store.clone()));
        let dfs = Some(dfs::DfsService::new(store.clone()));
        Self {
            id,
            observability,
            store: Some(store),
            owner_roots,
            dfs,
            watch_budget: watch::Budget::standard(),
            management_nodes: Default::default(),
            test_peer_nodes_by_der: Arc::new(HashMap::new()),
            enforce_peer_identity: false,
            node_tls: Arc::new(afs_transport::grpc::TlsConfig::Disabled),
        }
    }

    pub fn with_store_and_test_peer_identity(
        id: String,
        observability: Observability,
        store: Arc<dyn store::MetaStore>,
        test_peer_nodes_by_der: HashMap<Vec<u8>, String>,
        enforce_peer_identity: bool,
    ) -> Self {
        let owner_roots = Arc::new(owner_roots::StoreOwnerRootAuthority::new(store.clone()));
        let dfs = Some(dfs::DfsService::new(store.clone()));
        Self {
            id,
            observability,
            store: Some(store),
            owner_roots,
            dfs,
            watch_budget: watch::Budget::standard(),
            management_nodes: Default::default(),
            test_peer_nodes_by_der: Arc::new(test_peer_nodes_by_der),
            enforce_peer_identity,
            node_tls: Arc::new(afs_transport::grpc::TlsConfig::Disabled),
        }
    }

    /// Sets how to reach nodes for the recovery enquiry, from the config Meta
    /// serves with. Called once by `run` before the enquiry is made.
    pub(crate) fn with_node_tls(mut self, tls: afs_transport::grpc::TlsConfig) -> Self {
        self.node_tls = Arc::new(tls);
        self
    }

    pub fn ping(&self, node_id: &str) -> Result<String, afs_error::Error> {
        if node_id.len() > 128 {
            self.observability.record("meta", "ping", false);
            return Err(afs_error::Error::coded(
                afs_error::META_CATALOG_INVALID_REQUEST,
                "node_id exceeds 128 bytes",
            ));
        }
        self.observability.record("meta", "ping", true);
        afs_logging::info!("meta.ping";"caller"=>node_id,"instance"=>&self.id);
        Ok(format!("pong from {}", self.id))
    }

    /// Node registration is a business transition, not a tonic callback.
    /// Store records both the session and its replayable outcome before this
    /// method returns a session that other Nodes may discover.
    pub async fn register_node(
        &self,
        request: store::RequestKey,
        lease: store::NodeSessionLease,
    ) -> afs_error::Result<store::NodeSession> {
        let store = self
            .store
            .as_deref()
            .ok_or_else(store::unavailable_meta_store)?;
        let result = store.register_node_session(request, lease).await?;
        let outcome = match result {
            store::TxnOutcome::Committed { outcome, .. }
            | store::TxnOutcome::ConditionFailed {
                existing_outcome: Some(outcome),
                ..
            } if outcome.operation == store::StoreOperation::RegisterNode => outcome.result,
            _ => {
                return Err(afs_error::Error::coded(
                    afs_error::META_CATALOG_INVALID_REQUEST,
                    "node registration request could not be committed",
                ));
            }
        };
        match outcome {
            store::OperationResult::NodeSession(session) => Ok(session),
            _ => Err(afs_error::Error::coded(
                afs_error::META_CATALOG_INVALID_REQUEST,
                "node registration replay returned wrong result type",
            )),
        }
    }

    /// The visible Store snapshot contains only backend-ACKed sessions.
    pub async fn lookup_node(
        &self,
        node_id: &str,
    ) -> afs_error::Result<Option<store::NodeSession>> {
        let store = self
            .store
            .as_deref()
            .ok_or_else(store::unavailable_meta_store)?;
        let snapshot = store
            .read(store::MetaRead::CurrentNodeSession {
                node_id: node_id.to_owned(),
            })
            .await?;
        Ok(match snapshot.entity {
            Some(store::MetaEntity::NodeSession(session))
                if session.is_live_at_unix_ms(crate::clock::now_unix_ms()) =>
            {
                Some(session)
            }
            _ => None,
        })
    }

    /// A Node's own clean departure. The session must still be the node's
    /// current one; the transaction checks that itself, so a late or replayed
    /// request cannot take a newer session of the same node offline.
    ///
    /// The node's current-session entry is then removed, which is what a
    /// session expiring does, so the node is offline at once instead of after
    /// the lease. The session's own record stays, as a departed session's
    /// always does. This is a real state change and is persisted like any
    /// other: after a Meta restart the node is offline without waiting again.
    ///
    /// Returns whether this request took the session offline. A session that
    /// was already offline or superseded returns `false`, which is not an
    /// error for the departing Node.
    pub async fn unregister_node(
        &self,
        request: store::RequestKey,
        node_id: &str,
        session_id: &str,
    ) -> afs_error::Result<bool> {
        let store = self
            .store
            .as_deref()
            .ok_or_else(store::unavailable_meta_store)?;
        let mut leave = store::MetaTxn::new(request.clone(), store::StoreOperation::RegisterNode);
        leave.conditions.extend([
            store::TxnCondition::RequestAbsent(request.clone()),
            store::TxnCondition::NodeSessionCurrent {
                node_id: node_id.to_owned(),
                session_id: session_id.to_owned(),
            },
        ]);
        leave.mutations.extend([
            store::TxnMutation::Delete(store::MetaKey::CurrentNodeSession {
                node_id: node_id.to_owned(),
            }),
            store::TxnMutation::RecordRequestOutcome(store::RequestOutcome {
                request,
                operation: store::StoreOperation::RegisterNode,
                result: store::OperationResult::Empty,
            }),
        ]);
        match store.compare_and_commit(leave).await? {
            store::TxnOutcome::Committed { .. } => Ok(true),
            store::TxnOutcome::ConditionFailed { .. } => Ok(false),
        }
    }
}
/// 先恢复权威并初始化，再绑定两个端口并启动共享 Meta 的 gRPC 和 REST。
pub async fn run(cfg: Config, obs: Observability) -> Result<(), BoxError> {
    cfg.validate_runtime(Role::Meta)?;
    // Validate the transport identity policy before opening listeners or
    // touching a configured persistent backend. A filesystem authority must
    // never become partially available with CA-only authentication.
    let enforce_peer_identity = peer_identity_policy(&cfg)?;
    let security =
        afs_transport::grpc::SecurityManager::new_for_node(cfg.tls_config(), cfg.local_node_ip())?;
    let concrete_store = open_configured_store(&cfg).await?;
    if let Some(store) = &concrete_store {
        store.register_metrics(&obs.registry)?;
    }
    let store = concrete_store.map(|store| store as Arc<dyn store::MetaStore>);
    let owner_roots = store.as_ref().map_or_else(
        || {
            Arc::new(owner_roots::MissingOwnerRootAuthority)
                as Arc<dyn owner_roots::OwnerRootAuthority>
        },
        |store| {
            Arc::new(owner_roots::StoreOwnerRootAuthority::with_load_balancing(
                store.clone(),
                cfg.ownerfs_mkdir_load_balance,
            ))
        },
    );
    let dfs = if let Some(store) = store.as_ref() {
        let service = dfs::DfsService::with_durability_policy(
            store.clone(),
            crate::dfs::ReplicationConfig {
                desired_copies: cfg.dfs_desired_copies,
                sync_required_copies: cfg.dfs_sync_required_copies,
                min_distinct_nodes: cfg.dfs_min_distinct_nodes,
                min_distinct_failure_domains: cfg.dfs_min_distinct_failure_domains,
                local_copy: cfg.dfs_local_copy.into(),
            },
            cfg.dfs_external_backend.as_ref().map_or(
                crate::dfs::DfsDurabilityPolicy::NodeReplicated,
                |backend| crate::dfs::DfsDurabilityPolicy::ExternalBackend {
                    store_id: backend.store_id.clone(),
                    generation: backend.generation.clone(),
                },
            ),
        )
        .with_replica_failure_config(crate::dfs::ReplicaFailureConfig {
            policy: cfg.dfs_replica_failure_policy.into(),
            min_degraded_copies: cfg.dfs_min_degraded_copies,
        })
        .with_gc_grace_ms(cfg.dfs_gc_grace_ms);
        service.gc_metrics().register(&obs.registry)?;
        if cfg.dfs {
            service.initialize_replication_config().await?;
        }
        Some(service)
    } else {
        None
    };
    let state = Arc::new(
        Meta {
            id: cfg.id.clone(),
            observability: obs,
            store,
            owner_roots,
            dfs,
            watch_budget: watch::Budget::standard(),
            management_nodes: Default::default(),
            test_peer_nodes_by_der: Arc::new(HashMap::new()),
            enforce_peer_identity,
            node_tls: Arc::new(afs_transport::grpc::TlsConfig::Disabled),
        }
        .with_node_tls(cfg.tls_config()),
    );
    // The store is recovered and nothing is served yet: ask the nodes on
    // record which session each runs, so a node that kept running through the
    // restart is live again before it needs Meta.
    state.recover_node_sessions().await;
    let grpc = tokio::net::TcpListener::bind(cfg.grpc_listen).await?;
    let rest = tokio::net::TcpListener::bind(cfg.rest_listen).await?;
    let admin_token = cfg
        .management
        .token_file
        .as_deref()
        .map(crate::management::load_token)
        .transpose()?;
    let mut services = Services::new();
    let stop = services.stop.subscribe();
    let grpc_config = afs_transport::grpc::GrpcConfig::default();
    let incoming =
        grpc_config.configure_tcp_incoming(tonic::transport::server::TcpIncoming::from(grpc));
    let meta_service =
        afs_protocol::meta::meta_server::MetaServer::new(rpc::MetaRpc(state.clone()));
    let owner_service = afs_protocol::meta::owner_roots_server::OwnerRootsServer::new(
        rpc::OwnerRootsRpc(state.clone()),
    );
    let dfs_service =
        afs_protocol::meta::dfs_meta_server::DfsMetaServer::new(rpc::DfsMetaRpc(state.clone()));
    let incoming = security.incoming(incoming)?;
    let server = grpc_config.configure_server(tonic::transport::Server::builder());
    let rpc_counts = rpc_metrics::MetaRpcCountLayer::register(&state.observability.registry)?;
    services.spawn(async move {
        server
            .layer(rpc_counts)
            .layer(afs_tracing::GrpcServerTraceLayer::default())
            .add_service(meta_service)
            .add_service(owner_service)
            .add_service(dfs_service)
            .serve_with_incoming_shutdown(incoming, cancelled(stop))
            .await
            .map_err(Into::into)
    });
    let stop = services.stop.subscribe();
    services.spawn(async move {
        let mut router = rest::router(state.clone());
        if let Some(token) = admin_token {
            router = router.merge(rest::discovery_router(state, token));
        }
        axum::serve(rest, router)
            .with_graceful_shutdown(cancelled(stop))
            .await
            .map_err(Into::into)
    });
    afs_logging::info!("meta.ready";"grpc"=>cfg.grpc_listen.to_string(),"rest"=>cfg.rest_listen.to_string());
    services.run().await
}

/// Open and recover the configured authority before binding services.
/// Returns no authority when both filesystem modes are disabled. Configuration,
/// identity, corruption or persistence failures are returned without fallback.
/// Test launchers use this factory so they cannot select a different backend.
pub async fn open_configured_store(cfg: &Config) -> Result<Option<Arc<store::Store>>, BoxError> {
    if !cfg.ownerfs && !cfg.dfs {
        return Ok(None);
    }
    let limits = cfg.meta_log_limits()?;
    let maintenance = cfg.meta_maintenance_policy()?;
    let history = cfg.meta_history_limits()?;
    let log: Arc<dyn store::journal::MetaLog> = match cfg.meta_store {
        MetaStoreBackend::InMemory => {
            afs_logging::warn!("meta.store.memory_volatile"; "instance" => &cfg.id);
            Arc::new(store::journal::MemoryLog::new(
                store::journal::MemoryLogOptions {
                    record_max_bytes: limits.record_max_bytes,
                    batch_max_bytes: limits.batch_max_bytes,
                    wal_max_bytes: limits.wal_max_bytes,
                },
            )?)
        }
        #[cfg(any(feature = "meta-redis", feature = "meta-etcd"))]
        MetaStoreBackend::Redis | MetaStoreBackend::Etcd => open_kv_log(cfg, &limits).await?,
        // `meta_store_target` refuses these first; kept for direct callers.
        #[cfg(not(any(feature = "meta-redis", feature = "meta-etcd")))]
        MetaStoreBackend::Redis | MetaStoreBackend::Etcd => {
            return Err("afs-meta was built without the meta-redis and meta-etcd features".into());
        }
        MetaStoreBackend::LocalFile => {
            let path = cfg.data_dir.join("meta-store");
            Arc::new(
                tokio::task::spawn_blocking(move || {
                    store::local_log::LocalLog::open_with_checkpoint_limits(
                        path,
                        limits,
                        store::local_log::LocalCheckpointLimits::default(),
                    )
                })
                .await??,
            )
        }
    };
    Ok(Some(Arc::new(
        store::Store::open_log_with_options(
            log,
            store::StoreOptions {
                history,
                maintenance: Some(maintenance),
                ..store::StoreOptions::default()
            },
        )
        .await?,
    )))
}

/// Opens the Redis or etcd Meta log. A backend left out of the build is
/// refused by `meta_store_target` before this point.
#[cfg(any(feature = "meta-redis", feature = "meta-etcd"))]
async fn open_kv_log(
    cfg: &Config,
    limits: &store::local_log::LocalLogOptions,
) -> Result<Arc<dyn store::journal::MetaLog>, BoxError> {
    match cfg.meta_store_target(Role::Meta, true)? {
        #[cfg(feature = "meta-redis")]
        crate::config::MetaStoreTarget::Redis { url, prefix } => {
            afs_logging::info!("meta.store.redis"; "instance" => &cfg.id, "prefix" => &prefix);
            let options = kv_log_options(
                limits,
                store::journal::CheckpointLimits::default().image_max_bytes,
            );
            Ok(Arc::new(
                store::kv_log::RedisLog::open_redis(&url, &prefix, options).await?,
            ))
        }
        #[cfg(feature = "meta-etcd")]
        crate::config::MetaStoreTarget::Etcd {
            endpoints,
            prefix,
            max_request_bytes,
        } => {
            afs_logging::info!("meta.store.etcd"; "instance" => &cfg.id, "prefix" => &prefix);
            // etcd keeps old and new images and MVCC history inside its quota
            // (default 2 GiB): half the local bound.
            let options = kv_log_options(limits, store::ETCD_IMAGE_MAX_BYTES);
            Ok(Arc::new(
                store::kv_log::EtcdLog::open_etcd(
                    &endpoints,
                    &prefix,
                    max_request_bytes,
                    options,
                    &cfg.tls_config(),
                )
                .await?,
            ))
        }
        #[cfg(not(feature = "meta-redis"))]
        crate::config::MetaStoreTarget::Redis { .. } => {
            Err("afs-meta was built without the meta-redis feature".into())
        }
        #[cfg(not(feature = "meta-etcd"))]
        crate::config::MetaStoreTarget::Etcd { .. } => {
            Err("afs-meta was built without the meta-etcd feature".into())
        }
        crate::config::MetaStoreTarget::Local => {
            Err("redis/etcd Meta store without its endpoint".into())
        }
    }
}

#[cfg(any(feature = "meta-redis", feature = "meta-etcd"))]
fn kv_log_options(
    limits: &store::local_log::LocalLogOptions,
    image_max_bytes: usize,
) -> store::kv_log::KvLogOptions {
    store::kv_log::KvLogOptions {
        record_max_bytes: limits.record_max_bytes,
        batch_max_bytes: limits.batch_max_bytes,
        wal_max_bytes: limits.wal_max_bytes,
        image_max_bytes,
    }
}

fn peer_identity_policy(cfg: &Config) -> Result<bool, afs_error::Error> {
    let enforce_peer_identity = cfg.ownerfs || cfg.dfs;
    if enforce_peer_identity {
        let has_identity = match cfg.tls_config() {
            afs_transport::grpc::TlsConfig::Plain { allowed_node_ips }
            | afs_transport::grpc::TlsConfig::MutualTls {
                allowed_node_ips, ..
            } => !allowed_node_ips.is_empty(),
            afs_transport::grpc::TlsConfig::Disabled => false,
        };
        if !has_identity {
            return Err(config_invalid(
                "meta filesystem authority requires mTLS credentials or cluster_nodes plain identity",
            ));
        }
    }
    Ok(enforce_peer_identity)
}

fn config_invalid(message: impl Into<String>) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CONFIG_INVALID, message)
}

#[cfg(test)]
mod tests {
    use super::store::MetaStore;
    use super::*;
    use crate::config::{Cli, Role};
    use clap::Parser;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn p3_settings_factory_enforces_history_count_and_idle_expiry() {
        for backend in [MetaStoreBackend::LocalFile, MetaStoreBackend::InMemory] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = p3_config(dir.path(), backend);
            cfg.meta_request_outcomes_max = 1;
            cfg.meta_watch_events_max = 2;
            cfg.meta_request_retention_ms = 100;
            cfg.meta_watch_retention_ms = 100;
            let store = open_configured_store(&cfg).await.unwrap().unwrap();
            let first = store::RequestKey::new("settings", "first");
            let second = store::RequestKey::new("settings", "second");
            // Two real registrations, so two request outcomes are recorded.
            // Re-registering one session is a pure heartbeat and records none.
            for (index, key) in [first.clone(), second.clone()].into_iter().enumerate() {
                store
                    .register_node_session(key, p3_lease_n(index))
                    .await
                    .unwrap();
            }
            assert!(
                store
                    .read(store::MetaRead::RequestOutcome(first))
                    .await
                    .unwrap()
                    .request_outcome
                    .is_none()
            );
            assert!(
                store
                    .read(store::MetaRead::RequestOutcome(second.clone()))
                    .await
                    .unwrap()
                    .request_outcome
                    .is_some()
            );
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if store
                        .read(store::MetaRead::RequestOutcome(second.clone()))
                        .await
                        .unwrap()
                        .request_outcome
                        .is_none()
                        && matches!(
                            store.watch(store::StoreRevision::ZERO, 1).await.unwrap(),
                            store::WatchBatch::Compacted { .. }
                        )
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect(
                "configured history policy must affect the actual factory, including idle cleanup",
            );
            // Authority is not history: expiring replies/events must not erase the live session.
            assert!(
                store
                    .read(store::MetaRead::CurrentNodeSession {
                        node_id: "node-a".into()
                    })
                    .await
                    .unwrap()
                    .entity
                    .is_some()
            );
            drop(store);
            if backend == MetaStoreBackend::LocalFile {
                let reopened = p3_reopen_after_drop(&cfg).await;
                assert!(
                    reopened
                        .read(store::MetaRead::CurrentNodeSession {
                            node_id: "node-a".into()
                        })
                        .await
                        .unwrap()
                        .entity
                        .is_some()
                );
                assert!(
                    reopened
                        .read(store::MetaRead::RequestOutcome(second))
                        .await
                        .unwrap()
                        .request_outcome
                        .is_none()
                );
            }
        }
    }

    #[tokio::test]
    async fn p3_settings_factory_uses_checkpoint_schedule_and_segment_target() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = p3_config(dir.path(), MetaStoreBackend::LocalFile);
        cfg.meta_checkpoint_interval_ms = 25;
        cfg.meta_checkpoint_wal_records = 1;
        cfg.meta_wal_segment_bytes = 8192;
        cfg.meta_record_max_bytes = 4096;
        cfg.meta_batch_max_bytes = 8192;
        cfg.meta_wal_max_bytes = 128 * 1024;
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        let root = cfg.data_dir.join("meta-store");
        fn read_current(root: &std::path::Path) -> Option<Vec<u8>> {
            match std::fs::read(root.join("CURRENT")) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => panic!("cannot inspect CURRENT: {error}"),
            }
        }
        // An empty log needs no CURRENT until its first checkpoint/rotation.
        let initial_current = read_current(&root);
        store
            .register_node_session(
                store::RequestKey::new("settings", "checkpoint"),
                p3_lease_n(0),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if read_current(&root).is_some_and(|current| Some(current) != initial_current)
                    && std::fs::read_dir(&root)
                        .unwrap()
                        .filter_map(|entry| entry.ok())
                        .any(|entry| {
                            entry.file_name().to_str().is_some_and(|name| {
                                name.starts_with("checkpoint-") && name.ends_with(".bin")
                            })
                        })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("factory must use configured sub-second checkpoint schedule, not the default 60s");
        // Each framed operation is below the configured record limit. The small
        // segment target must rotate under a bounded series of real commits.
        for id in 0..32 {
            store
                .register_node_session(
                    store::RequestKey::new("settings", format!("rotate-{id}")),
                    p3_lease_n(id + 1),
                )
                .await
                .unwrap();
        }
        assert!(
            std::fs::read_dir(&root)
                .unwrap()
                .filter_map(|entry| entry.ok())
                .any(|entry| {
                    entry.file_name().to_str().is_some_and(|name| {
                        name.starts_with("wal-") && name != "wal-00000000000000000001.log"
                    })
                }),
            "actual configured LocalLog must rotate, not only print a different setting"
        );
    }

    #[tokio::test]
    async fn p3_configured_local_store_uses_canonical_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::resolve(
            Role::Meta,
            Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
        )
        .unwrap();
        cfg.dfs = true;
        cfg.meta_store = MetaStoreBackend::LocalFile;
        cfg.data_dir = dir.path().to_owned();
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        assert!(
            cfg.data_dir.join("meta-store/IDENTITY").is_file(),
            "production local-file startup must select canonical operation log"
        );
        assert!(!cfg.data_dir.join("meta-store/snapshot").exists());
        drop(store);
    }

    fn p3_config(dir: &std::path::Path, backend: MetaStoreBackend) -> Config {
        let mut cfg = Config::resolve(
            Role::Meta,
            Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
        )
        .unwrap();
        cfg.dfs = true;
        cfg.meta_store = backend;
        cfg.data_dir = dir.to_owned();
        cfg
    }

    fn p3_lease() -> store::NodeSessionLease {
        store::NodeSessionLease {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            grpc_addr: "http://node-a:7400".into(),
            data_addr: "http://node-a:7500".into(),
            rest_addr: "http://node-a:7600".into(),
            nfs_addr: String::new(),
            ownerfs_enabled: true,
            storage_devices: Vec::new(),
            lease_ttl: Duration::from_secs(60),
        }
    }

    /// A registration that is a real change, so it is always recorded: each
    /// call is a new session of the same node. Tests that need a series of
    /// persisted registrations use it, because re-registering one session is
    /// a pure heartbeat and is served from memory.
    fn p3_lease_n(n: usize) -> store::NodeSessionLease {
        store::NodeSessionLease {
            session_id: format!("session-{n}"),
            ..p3_lease()
        }
    }

    async fn p3_reopen_after_drop(cfg: &Config) -> Arc<dyn store::MetaStore> {
        // Store's existing commit task owns the log until it observes channel close.
        // Retry only that known lock-release race; never hide recovery failures.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match open_configured_store(cfg).await {
                    Ok(store) => break store.unwrap() as Arc<dyn store::MetaStore>,
                    Err(error) if error.to_string().contains("Meta log already locked") => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("unexpected recovery error: {error}"),
                }
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn p3_configured_local_restart_preserves_identity_session_and_original_reply() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = p3_config(dir.path(), MetaStoreBackend::LocalFile);
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        let meta = Meta::with_store(
            "restart".into(),
            Observability::new().unwrap(),
            store.clone(),
        );
        let request = store::RequestKey::new("node-a", "register-a");
        let first = meta
            .register_node(request.clone(), p3_lease())
            .await
            .unwrap();
        let root = cfg.data_dir.join("meta-store");
        let identity = std::fs::read(root.join("IDENTITY")).unwrap();
        let wal = root.join("wal-00000000000000000001.log");
        let bytes = std::fs::read(&wal).unwrap();
        assert!(bytes.len() > store::local_log::LOG_HEADER_BYTES as usize);
        assert!(!root.join("wal").exists());
        assert!(!root.join("snapshot").exists());
        drop(meta);
        drop(store);
        let reopened = p3_reopen_after_drop(&cfg).await;
        assert!(reopened.backend_readiness().await.unwrap().persistent_ready);
        let meta = Meta::with_store("restart".into(), Observability::new().unwrap(), reopened);
        assert_eq!(
            meta.lookup_node("node-a").await.unwrap(),
            Some(first.clone())
        );
        assert_eq!(
            meta.register_node(request, p3_lease()).await.unwrap(),
            first
        );
        assert_eq!(std::fs::read(root.join("IDENTITY")).unwrap(), identity);
        assert_eq!(
            std::fs::read(wal).unwrap(),
            bytes,
            "retry must not append or renew"
        );
    }

    /// A node that leaves on purpose is offline at once, and that is
    /// persisted: a restarted Meta finds it offline without waiting for the
    /// lease. A repeated or late request for a session that is no longer
    /// current changes nothing.
    #[tokio::test]
    async fn unregister_takes_the_current_session_offline_and_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = p3_config(dir.path(), MetaStoreBackend::LocalFile);
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        let meta = Meta::with_store(
            "unregister".into(),
            Observability::new().unwrap(),
            store.clone(),
        );
        meta.register_node(store::RequestKey::new("node-a", "register-a"), p3_lease())
            .await
            .unwrap();
        assert!(meta.lookup_node("node-a").await.unwrap().is_some());

        assert!(
            meta.unregister_node(
                store::RequestKey::new("node-a/session-a", "leave-a"),
                "node-a",
                "session-a",
            )
            .await
            .unwrap()
        );
        assert!(
            meta.lookup_node("node-a").await.unwrap().is_none(),
            "the node must be offline at once"
        );

        // The same request again, and one for a session that is not the
        // node's current one, write nothing.
        let records = store
            .read(store::MetaRead::CurrentNodeSession {
                node_id: "node-a".into(),
            })
            .await
            .unwrap()
            .revision;
        assert!(
            !meta
                .unregister_node(
                    store::RequestKey::new("node-a/session-a", "leave-a"),
                    "node-a",
                    "session-a",
                )
                .await
                .unwrap()
        );
        assert!(
            !meta
                .unregister_node(
                    store::RequestKey::new("node-a/session-z", "leave-z"),
                    "node-a",
                    "session-z",
                )
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .read(store::MetaRead::CurrentNodeSession {
                    node_id: "node-a".into(),
                })
                .await
                .unwrap()
                .revision,
            records
        );
        drop(meta);
        drop(store);

        let reopened = p3_reopen_after_drop(&cfg).await;
        let meta = Meta::with_store("unregister".into(), Observability::new().unwrap(), reopened);
        assert!(
            meta.lookup_node("node-a").await.unwrap().is_none(),
            "a restarted Meta must still find the node offline"
        );
    }

    /// A late departure of an old session cannot take the node's newer
    /// session offline.
    #[tokio::test]
    async fn a_late_unregister_cannot_take_a_newer_session_offline() {
        // Kept alive for the test: the directory goes when this is dropped.
        let dir = tempfile::tempdir().unwrap();
        let store = open_configured_store(&p3_config(dir.path(), MetaStoreBackend::LocalFile))
            .await
            .unwrap()
            .unwrap();
        let meta = Meta::with_store("late".into(), Observability::new().unwrap(), store);
        for (index, session) in ["session-a", "session-b"].into_iter().enumerate() {
            meta.register_node(
                store::RequestKey::new("node-a", format!("register-{index}")),
                store::NodeSessionLease {
                    session_id: session.into(),
                    ..p3_lease()
                },
            )
            .await
            .unwrap();
        }
        assert!(
            !meta
                .unregister_node(
                    store::RequestKey::new("node-a/session-a", "leave-too-late"),
                    "node-a",
                    "session-a",
                )
                .await
                .unwrap()
        );
        assert!(
            matches!(
                meta.lookup_node("node-a").await.unwrap(),
                Some(session) if session.session_id == "session-b"
            ),
            "the newer session must stay online"
        );
    }

    #[tokio::test]
    async fn p3_configured_memory_is_volatile_and_uses_framed_record_limit() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = p3_config(dir.path(), MetaStoreBackend::InMemory);
        cfg.meta_record_max_bytes = 256;
        cfg.meta_batch_max_bytes = 256;
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        let mut lease = p3_lease();
        lease.grpc_addr = "x".repeat(1024);
        let error = store
            .register_node_session(store::RequestKey::new("a", "too-large"), lease)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("byte limit"), "{error}");
        let readiness = store.backend_readiness().await.unwrap();
        assert!(readiness.healthy);
        assert_eq!(readiness.persistence, store::BackendPersistence::Volatile);
        assert!(!readiness.persistent_ready);
        assert!(
            store
                .read(store::MetaRead::CurrentNodeSession {
                    node_id: "node-a".into()
                })
                .await
                .unwrap()
                .entity
                .is_none()
        );
        drop(store);
        cfg.meta_record_max_bytes = 4096;
        cfg.meta_batch_max_bytes = 4096;
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        store
            .register_node_session(store::RequestKey::new("a", "accepted"), p3_lease())
            .await
            .unwrap();
        drop(store);
        let store = open_configured_store(&cfg).await.unwrap().unwrap();
        assert!(
            store
                .read(store::MetaRead::CurrentNodeSession {
                    node_id: "node-a".into()
                })
                .await
                .unwrap()
                .entity
                .is_none()
        );
        assert!(!cfg.data_dir.join("meta-store").exists());
    }

    #[tokio::test]
    async fn p3_configured_recovery_rejects_complete_corruption_without_rewriting_it() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = p3_config(dir.path(), MetaStoreBackend::LocalFile);
        let root = cfg.data_dir.join("meta-store");
        let log = Arc::new(
            store::local_log::LocalLog::open(&root, cfg.meta_log_limits().unwrap()).unwrap(),
        );
        let store = store::Store::open_log(log.clone()).await.unwrap();
        store::MetaStore::register_node_session(
            &store,
            store::RequestKey::new("a", "corrupt"),
            p3_lease(),
        )
        .await
        .unwrap();
        drop(store);
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&log) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(log);
        let identity = std::fs::read(root.join("IDENTITY")).unwrap();
        let wal = root.join("wal-00000000000000000001.log");
        let mut bytes = std::fs::read(&wal).unwrap();
        bytes[store::local_log::LOG_HEADER_BYTES as usize + 8] ^= 1;
        std::fs::write(&wal, &bytes).unwrap();
        let error = match open_configured_store(&cfg).await {
            Err(error) => error,
            Ok(_) => panic!("corrupt authority was accepted"),
        };
        assert!(error.to_string().contains("offset 4096"), "{error}");
        assert_eq!(std::fs::read(wal).unwrap(), bytes);
        assert_eq!(std::fs::read(root.join("IDENTITY")).unwrap(), identity);
    }

    #[tokio::test]
    async fn p3_production_recovery_rejects_legacy_without_rewriting_it() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = p3_config(dir.path(), MetaStoreBackend::LocalFile);
        let root = cfg.data_dir.join("meta-store");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("snapshot"), b"preserved old-format bytes").unwrap();
        let error = match open_configured_store(&cfg).await {
            Err(error) => error,
            Ok(_) => panic!("legacy authority was accepted"),
        };
        assert!(
            error
                .to_string()
                .contains("nonempty directory without IDENTITY"),
            "{error}"
        );
        assert_eq!(
            std::fs::read(root.join("snapshot")).unwrap(),
            b"preserved old-format bytes"
        );
        assert!(!root.join("IDENTITY").exists());
        assert!(!root.join("wal-00000000000000000001.log").exists());
    }

    #[tokio::test]
    async fn invalid_tls_material_fails_before_opening_the_backend() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::resolve(
            Role::Meta,
            Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
        )
        .unwrap();
        cfg.ownerfs = false;
        cfg.dfs = false;
        cfg.meta_store = MetaStoreBackend::LocalFile;
        cfg.data_dir = dir.path().join("must-not-be-created");
        cfg.id = "node-10-0-0-11".into();
        cfg.auth_mode = crate::config::AuthMode::Mtls;
        cfg.tls_encryption_enabled = true;
        cfg.cluster_nodes = vec![std::net::Ipv4Addr::new(10, 0, 0, 11)];
        cfg.tls_ca_certificate = Some(dir.path().join("missing-ca.pem"));
        cfg.tls_identity_certificate = Some(dir.path().join("missing-node.pem"));
        cfg.tls_identity_private_key = Some(dir.path().join("missing-node.key"));

        run(cfg, Observability::new().unwrap()).await.unwrap_err();
        assert!(!dir.path().join("must-not-be-created").exists());
    }

    #[test]
    fn dfs_authority_requires_cluster_ip_bindings() {
        let mut cfg = Config::resolve(
            Role::Meta,
            Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
        )
        .unwrap();
        cfg.ownerfs = false;
        cfg.dfs = true;
        cfg.cluster_nodes.clear();

        let error = peer_identity_policy(&cfg).unwrap_err();
        assert_eq!(error.code(), afs_error::CONFIG_INVALID);
        assert!(error.to_string().contains("cluster_nodes"));

        cfg.dfs = false;
        let enforced = peer_identity_policy(&cfg).unwrap();
        assert!(!enforced);
    }

    #[tokio::test]
    async fn production_dfs_startup_rejects_ca_only_identity_before_backend_or_listeners() {
        let mut cfg = Config::resolve(
            Role::Meta,
            Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
        )
        .unwrap();
        cfg.ownerfs = false;
        cfg.dfs = true;
        cfg.cluster_nodes.clear();

        let error = run(cfg, Observability::new().unwrap()).await.unwrap_err();
        assert!(error.to_string().contains("cluster_nodes"));
    }

    #[test]
    fn filesystem_authority_accepts_plain_cluster_identity() {
        for (ownerfs, dfs) in [(true, false), (false, true)] {
            let mut cfg = Config::resolve(
                Role::Meta,
                Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
            )
            .unwrap();
            cfg.ownerfs = ownerfs;
            cfg.dfs = dfs;
            cfg.cluster_nodes = vec![std::net::Ipv4Addr::new(10, 0, 0, 11)];

            assert!(peer_identity_policy(&cfg).unwrap());
            assert!(matches!(
                cfg.tls_config(),
                afs_transport::grpc::TlsConfig::Plain { .. }
            ));
        }
    }

    #[test]
    fn filesystem_authority_accepts_mutual_tls_with_cluster_ip_bindings() {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("node.der");
        std::fs::write(&cert, [1, 2, 3, 4]).unwrap();
        for (ownerfs, dfs) in [(true, false), (false, true)] {
            let mut cfg = Config::resolve(
                Role::Meta,
                Cli::parse_from(["afs-meta", "--meta-store", "local-file"]),
            )
            .unwrap();
            cfg.ownerfs = ownerfs;
            cfg.dfs = dfs;
            cfg.cluster_nodes = vec![std::net::Ipv4Addr::new(10, 0, 0, 11)];
            cfg.auth_mode = crate::config::AuthMode::Mtls;
            cfg.tls_encryption_enabled = true;
            cfg.tls_ca_certificate = Some(dir.path().join("ca.crt"));
            cfg.tls_identity_certificate = Some(dir.path().join("meta.crt"));
            cfg.tls_identity_private_key = Some(dir.path().join("meta.key"));

            let enforced = peer_identity_policy(&cfg).unwrap();
            assert!(enforced);
        }
    }

    #[tokio::test]
    async fn lookup_node_treats_expired_current_session_as_absent() {
        let store = Arc::new(
            store::Store::open_log(Arc::new(
                store::journal::MemoryLog::new(Default::default()).unwrap(),
            ))
            .await
            .unwrap(),
        );
        let meta = Meta::with_store(
            "meta-test".into(),
            Observability::new().unwrap(),
            store.clone(),
        );
        meta.register_node(
            store::RequestKey::new("node-a", "register-1"),
            store::NodeSessionLease {
                node_id: "node-a".into(),
                session_id: "session-1".into(),
                grpc_addr: "http://node-a:7400".into(),
                data_addr: "http://node-a:7500".into(),
                rest_addr: "http://node-a:7600".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_nanos(1),
            },
        )
        .await
        .unwrap();

        assert!(meta.lookup_node("node-a").await.unwrap().is_none());
    }
}
