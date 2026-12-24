//! Published identities may be replayed while their original response is in flight.
use super::*;

impl State {
    /// A retry via another API Server can resolve a different soft preference
    /// for the same Local mount. Keep the admitted choice and compare every
    /// other field, including the tenant, mounts and hard placement rules.
    pub(super) fn restore_pending_preference(&self, spec: &mut EnvironmentSpec, request_id: &str) {
        use adx_core::execution::{MountSource, StorageSource};
        let Some(stored) = self.lifecycle.environments.get(&spec.id) else {
            return;
        };
        if stored.result.is_none()
            && !stored.invalidated
            && stored.recovery.is_none()
            && !request_id.is_empty()
            && stored.spec.tenant_id == spec.tenant_id
            && stored
                .creation
                .as_ref()
                .is_some_and(|c| c.request_id == request_id)
            && spec
                .execution
                .mounts
                .iter()
                .any(|mount| matches!(mount.source, MountSource::Inline(StorageSource::Local(_))))
        {
            spec.scheduling
                .preferred_node
                .clone_from(&stored.spec.scheduling.preferred_node);
        }
    }
}

impl CoordinatorRpc {
    /// Only durable results may bypass a contended identity guard. A miss is
    /// discarded: after acquiring the guard the caller inspects again.
    pub(super) async fn replay_contended_create(
        &self,
        raw: &pb::EnvironmentSpec,
        request_id: &str,
        deadline: adx_transport::deadline::Deadline,
    ) -> std::result::Result<Option<pb::EnvironmentResult>, Status> {
        tokio::time::timeout_at(
            deadline.instant(),
            Box::pin(async {
                use crate::storage::CreateInspection;
                let session = &self.0.session;
                let inspection = if request_id.is_empty() {
                    match session.get(&raw.id).await {
                        Ok(stored) => CreateInspection::Current(Some(stored)),
                        Err(Error::NotFound) => CreateInspection::Current(None),
                        Err(error) => return Err(status(error)),
                    }
                } else {
                    self.0
                        .create_inspections
                        .inspect(&raw.tenant_id, request_id, &raw.id)
                        .await
                        .map_err(status)?
                };
                let stored = match inspection {
                    CreateInspection::Replay(receipt) => {
                        session.resolve_receipt(receipt).await.map_err(status)?
                    }
                    CreateInspection::Current(Some(stored)) => {
                        if stored.spec.tenant_id != raw.tenant_id {
                            return Err(Status::not_found("environment not found"));
                        }
                        let Some(record) = stored.result.clone() else {
                            return Ok(None);
                        };
                        if record.state == EnvironmentState::Running {
                            Box::pin(session.publish_existing(record, request_id))
                                .await
                                .map_err(status)?
                        } else {
                            stored
                        }
                    }
                    CreateInspection::Current(None) => return Ok(None),
                };
                Ok(Some(pb::EnvironmentResult {
                    newly_created: false,
                    record: Some((&stored).try_into().map_err(status)?),
                    durability: pb::Durability::Published as i32,
                    ..Default::default()
                }))
            }),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("create deadline inspecting a contended identity"))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (
        cancellation_test_redis::Redis,
        CoordinatorRpc,
        EnvironmentRecord,
    ) {
        let redis = cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let record: EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec":{"id":"published","tenant_id":"tenant","image":"image","runtime_class":"runsc",
                "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
            "assignment":{"environment_id":"published","node_id":"node","shard_id":0,"generation":1,"devices":[]},
            "state":"Running","revision":1,"runtime":{"id":"published-1","ip":"10.0.0.1","control_token_hash":vec![1u8;32]},
            "resources_held":true,"restart_attempts":0,"restart_pending":false
        }))
        .unwrap();
        session
            .publish_initial(record.clone(), "original-request", "")
            .await
            .unwrap();
        (redis, rpc, record)
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn published_request_replays_before_the_original_identity_guard_is_released() {
        let (_redis, rpc, record) = fixture().await;
        let key = serde_json::to_string(&("request", "tenant", "original-request")).unwrap();
        let _guard = rpc.create_guard(key).await;
        let mut raw: pb::EnvironmentSpec = record.spec.clone().into();
        raw.id = "different-name".into();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            rpc.create(
                raw,
                Duration::from_secs(1),
                adx_transport::deadline::Deadline::after(Duration::from_secs(5)).unwrap(),
                None,
                "original-request".into(),
            ),
        )
        .await
        .expect("published replay must not wait for the held request guard")
        .unwrap();
        assert!(!result.newly_created);
        assert_eq!(result.record.unwrap().spec.unwrap().id, "published");
        assert!(matches!(
            rpc.0.session.get("different-name").await,
            Err(Error::NotFound)
        ));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn published_environment_replays_before_its_identity_guard_is_released() {
        let (_redis, rpc, record) = fixture().await;
        let _guard = rpc.create_guard("environment:published".into()).await;
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            rpc.create(
                record.spec.clone().into(),
                Duration::from_secs(1),
                adx_transport::deadline::Deadline::after(Duration::from_secs(5)).unwrap(),
                None,
                "alias-request".into(),
            ),
        )
        .await
        .expect("published replay must not wait for the held environment guard")
        .unwrap();
        assert!(!result.newly_created);
        assert_eq!(result.record.unwrap().spec.unwrap().id, "published");
        assert_eq!(
            rpc.0
                .session
                .published_request("tenant", "alias-request")
                .await
                .unwrap()
                .unwrap()
                .spec
                .id,
            "published"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn contention_replay_does_not_expose_another_tenants_environment() {
        let (_redis, rpc, record) = fixture().await;
        let _guard = rpc.create_guard("environment:published".into()).await;
        let mut raw: pb::EnvironmentSpec = record.spec.clone().into();
        raw.tenant_id = "other-tenant".into();
        let error = rpc
            .create(
                raw,
                Duration::from_secs(1),
                adx_transport::deadline::Deadline::after(Duration::from_secs(5)).unwrap(),
                None,
                "original-request".into(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn an_unpublished_name_cannot_bypass_a_contended_identity_guard() {
        let (_redis, rpc, record) = fixture().await;
        let mut raw: pb::EnvironmentSpec = record.spec.clone().into();
        raw.id = "unpublished".into();
        let _guard = rpc.create_guard("environment:unpublished".into()).await;
        let result = rpc
            .create(
                raw,
                Duration::from_secs(1),
                adx_transport::deadline::Deadline::after(Duration::from_millis(100)).unwrap(),
                None,
                "new-request".into(),
            )
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert!(matches!(
            rpc.0.session.get("unpublished").await,
            Err(Error::NotFound)
        ));
    }
}
