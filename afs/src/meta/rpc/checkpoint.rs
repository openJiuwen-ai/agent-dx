use super::{authenticated_node_id, invalid, permission_denied};
use crate::{
    checkpoint::{Identity, export_owned_by, valid_export_path},
    meta::{
        Meta,
        store::{
            CheckpointStoreRecord, MetaEntity, MetaKey, MetaRead, MetaReadView, MetaStore, MetaTxn,
            OperationResult, RequestKey, RequestOutcome, StoreOperation, TxnCondition, TxnMutation,
            TxnOutcome,
        },
    },
};
use afs_protocol::meta::{
    CheckpointStoreLocation, CheckpointStoreLookup, CheckpointStoreRegister,
    checkpoint_stores_server::CheckpointStores,
};
use std::{net::Ipv4Addr, path::Path, sync::Arc};
use tonic::{Request, Response, Status};

pub(in crate::meta) struct CheckpointStoresRpc(pub Arc<Meta>);

fn storage_error(err: afs_error::Error) -> Status {
    afs_transport::grpc::error_status::error_to_status(err)
}

impl CheckpointStoresRpc {
    fn authenticate<T>(&self, request: &Request<T>) -> Result<String, Status> {
        if afs_transport::grpc::peer_certificates(request).is_none_or(|certs| certs.is_empty()) {
            return Err(permission_denied(
                "checkpoint metadata requires an actual mTLS peer certificate",
            ));
        }
        authenticated_node_id(&self.0, request)?
            .ok_or_else(|| permission_denied("checkpoint metadata requires authenticated AFS mTLS"))
    }

    fn store(&self) -> Result<&dyn MetaStore, Status> {
        self.0
            .store
            .as_deref()
            .ok_or_else(|| Status::unavailable("checkpoint metadata unavailable"))
    }
}

fn check_caller(authenticated: &str, request: &CheckpointStoreLookup) -> Result<(), Status> {
    if authenticated != request.node_id {
        return Err(permission_denied(
            "checkpoint request node differs from authenticated peer",
        ));
    }
    if !(Identity {
        store_id: request.store_id.clone(),
        incarnation: request.incarnation.clone(),
    })
    .valid()
        || !crate::config::is_safe_node_id(&request.session_id)
    {
        return Err(invalid("invalid checkpoint identity or session"));
    }
    Ok(())
}

async fn current(view: &MetaReadView, node_id: &str, session_id: &str) -> Result<bool, Status> {
    let snapshot = view
        .read(MetaRead::CurrentNodeSession {
            node_id: node_id.into(),
        })
        .await
        .map_err(storage_error)?;
    Ok(matches!(snapshot.entity, Some(MetaEntity::NodeSession(s))
        if s.ownerfs_enabled
            && s.session_id == session_id
            && s.is_live_at_unix_ms(crate::clock::now_unix_ms())))
}

async fn require_live(view: &MetaReadView, caller: &CheckpointStoreLookup) -> Result<(), Status> {
    if !current(view, &caller.node_id, &caller.session_id).await? {
        return Err(permission_denied(
            "checkpoint request requires the current live Node session",
        ));
    }
    Ok(())
}

async fn read_record(
    view: &MetaReadView,
    identity: &CheckpointStoreLookup,
) -> Result<Option<CheckpointStoreRecord>, Status> {
    match view
        .read(MetaRead::CheckpointStore {
            store_id: identity.store_id.clone(),
            incarnation: identity.incarnation.clone(),
        })
        .await
        .map_err(storage_error)?
        .entity
    {
        Some(MetaEntity::CheckpointStore(record)) => Ok(Some(record)),
        None => Ok(None),
        Some(_) => Err(Status::internal("invalid checkpoint metadata record")),
    }
}

fn location(record: CheckpointStoreRecord) -> CheckpointStoreLocation {
    CheckpointStoreLocation {
        store_id: record.store_id,
        incarnation: record.incarnation,
        home_node_id: record.home_node_id,
        home_session_id: record.home_session_id,
        export_host: record.export_host,
        export_path: record.export_path,
    }
}

async fn register_store(
    store: &dyn MetaStore,
    caller: &CheckpointStoreLookup,
    desired: CheckpointStoreRecord,
    request_id: String,
) -> Result<CheckpointStoreLocation, Status> {
    let request = RequestKey::new(
        format!("checkpoint:{}:{}", caller.node_id, caller.session_id),
        request_id,
    );
    for _ in 0..4 {
        let view = store.read_view().await.map_err(storage_error)?;
        require_live(&view, caller).await?;
        let existing = read_record(&view, caller).await?;
        if let Some(previous) = &existing {
            if previous.home_node_id != caller.node_id {
                return Err(Status::already_exists(
                    "checkpoint instance already belongs to another Node",
                ));
            }
            if previous.home_session_id == caller.session_id && previous != &desired {
                return Err(Status::already_exists(
                    "checkpoint export cannot change within a Node session",
                ));
            }
            if previous == &desired {
                return Ok(location(desired));
            }
        }
        let mut txn = MetaTxn::new(request.clone(), StoreOperation::RegisterCheckpointStore);
        txn.conditions.push(TxnCondition::NodeSessionCurrent {
            node_id: caller.node_id.clone(),
            session_id: caller.session_id.clone(),
        });
        txn.conditions
            .push(TxnCondition::RequestAbsent(request.clone()));
        txn.conditions.push(match existing {
            Some(record) => TxnCondition::EntityEquals(MetaEntity::CheckpointStore(record)),
            None => TxnCondition::Missing(MetaKey::CheckpointStore {
                store_id: caller.store_id.clone(),
                incarnation: caller.incarnation.clone(),
            }),
        });
        txn.mutations
            .push(TxnMutation::Put(MetaEntity::CheckpointStore(
                desired.clone(),
            )));
        txn.mutations
            .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
                request: request.clone(),
                operation: txn.operation,
                result: OperationResult::Empty,
            }));
        if matches!(
            store.compare_and_commit(txn).await.map_err(storage_error)?,
            TxnOutcome::Committed { .. }
        ) {
            return Ok(location(desired));
        }
    }
    Err(Status::aborted(
        "checkpoint registration changed concurrently; retry",
    ))
}

#[tonic::async_trait]
impl CheckpointStores for CheckpointStoresRpc {
    async fn register(
        &self,
        request: Request<CheckpointStoreRegister>,
    ) -> Result<Response<CheckpointStoreLocation>, Status> {
        let authenticated = self.authenticate(&request)?;
        let request = request.into_inner();
        let caller = request
            .identity
            .ok_or_else(|| invalid("checkpoint identity required"))?;
        check_caller(&authenticated, &caller)?;
        if request.request_id.is_empty() || request.request_id.len() > 256 {
            return Err(invalid("checkpoint registration request id is invalid"));
        }
        let host: Ipv4Addr = request
            .export_host
            .parse()
            .map_err(|_| invalid("checkpoint export host must be an IP address"))?;
        if !valid_export_path(Path::new(&request.export_path))
            || !export_owned_by(host, &caller.node_id)
        {
            return Err(invalid("invalid checkpoint export"));
        }
        let desired = CheckpointStoreRecord {
            store_id: caller.store_id.clone(),
            incarnation: caller.incarnation.clone(),
            home_node_id: caller.node_id.clone(),
            home_session_id: caller.session_id.clone(),
            export_host: host.to_string(),
            export_path: request.export_path,
        };
        register_store(self.store()?, &caller, desired, request.request_id)
            .await
            .map(Response::new)
    }

    async fn lookup(
        &self,
        request: Request<CheckpointStoreLookup>,
    ) -> Result<Response<CheckpointStoreLocation>, Status> {
        let authenticated = self.authenticate(&request)?;
        let caller = request.into_inner();
        check_caller(&authenticated, &caller)?;
        let view = self.store()?.read_view().await.map_err(storage_error)?;
        require_live(&view, &caller).await?;
        let record = read_record(&view, &caller)
            .await?
            .ok_or_else(|| Status::not_found("checkpoint instance not registered"))?;
        if !current(&view, &record.home_node_id, &record.home_session_id).await? {
            return Err(Status::unavailable("checkpoint home session is not live"));
        }
        Ok(Response::new(location(record)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::store::{NodeSessionLease, Store, journal::MemoryLog};
    use std::time::Duration;

    async fn register_node(store: &Store, node: &str, session: &str) {
        let outcome = store
            .register_node_session(
                RequestKey::new(node, format!("node-{session}")),
                NodeSessionLease {
                    node_id: node.into(),
                    session_id: session.into(),
                    grpc_addr: "https://192.0.2.1:7400".into(),
                    data_addr: "https://192.0.2.1:7500".into(),
                    rest_addr: "http://192.0.2.1:7600".into(),
                    nfs_addr: String::new(),
                    ownerfs_enabled: true,
                    storage_devices: Vec::new(),
                    lease_ttl: Duration::from_secs(60),
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, TxnOutcome::Committed { .. }));
    }

    fn caller(node: &str, session: &str) -> CheckpointStoreLookup {
        CheckpointStoreLookup {
            node_id: node.into(),
            session_id: session.into(),
            store_id: "store".into(),
            incarnation: "disk".into(),
        }
    }

    fn record(caller: &CheckpointStoreLookup) -> CheckpointStoreRecord {
        CheckpointStoreRecord {
            store_id: caller.store_id.clone(),
            incarnation: caller.incarnation.clone(),
            home_node_id: caller.node_id.clone(),
            home_session_id: caller.session_id.clone(),
            export_host: "192.0.2.1".into(),
            export_path: "/checkpoint".into(),
        }
    }

    #[tokio::test]
    async fn checkpoint_registration_is_replayable_but_binding_and_session_are_fenced() {
        let log = Arc::new(MemoryLog::new(Default::default()).unwrap());
        let store = Store::open_log(log.clone()).await.unwrap();
        let home = caller("owner", "old");
        register_node(&store, "owner", "old").await;
        register_node(&store, "other", "live").await;
        register_store(&store, &home, record(&home), "one".into())
            .await
            .unwrap();
        register_store(&store, &home, record(&home), "two".into())
            .await
            .unwrap();
        let other = caller("other", "live");
        assert_eq!(
            register_store(&store, &other, record(&other), "three".into())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );
        let replacement = caller("owner", "new");
        register_node(&store, "owner", "new").await;
        assert_eq!(
            register_store(&store, &home, record(&home), "one".into())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        let view = store.read_view().await.unwrap();
        assert!(!current(&view, "owner", "old").await.unwrap());
        drop(view);
        register_store(&store, &replacement, record(&replacement), "four".into())
            .await
            .unwrap();
        drop(store);
        let replayed = Store::open_log(Arc::new(log.reopen())).await.unwrap();
        let view = replayed.read_view().await.unwrap();
        assert_eq!(
            read_record(&view, &replacement).await.unwrap(),
            Some(record(&replacement))
        );
    }
}
