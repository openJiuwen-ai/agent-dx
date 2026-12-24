//! Published identities may be replayed while their original response is in flight.
use super::*;

impl StoredEnvironment {
    pub(super) fn normalize_create_retry(
        &self,
        retry: &mut EnvironmentSpec,
        request_id: &str,
        policy: Option<&CreationResourcePolicy>,
    ) -> Option<&CreationSummary> {
        use adx_core::execution::{MountSource, StorageSource};

        let creation = self.creation.as_ref()?;
        if self.invalidated
            || self.recovery.is_some()
            || request_id.is_empty()
            || creation.request_id != request_id
            || self.spec.tenant_id != retry.tenant_id
        {
            return None;
        }
        match &self.result {
            None => {
                // Replicas may pick different soft preferences for an inline Local mount.
                if retry.execution.mounts.iter().any(|mount| {
                    matches!(mount.source, MountSource::Inline(StorageSource::Local(_)))
                }) {
                    retry
                        .scheduling
                        .preferred_node
                        .clone_from(&self.spec.scheduling.preferred_node);
                }
            }
            // A LocalFirst owner can finish while a batch hands back its existing owner.
            Some(record) if record.state == EnvironmentState::Running => {}
            Some(_) => return None,
        }
        creation
            .restore_admitted_resources(&self.spec, retry, request_id, policy)
            .then_some(creation)
    }
}

impl State {
    pub(super) fn normalize_create_retry(
        &self,
        retry: &mut EnvironmentSpec,
        request_id: &str,
        policy: Option<&CreationResourcePolicy>,
    ) -> Option<CreationSummary> {
        if let Some(stored) = self.lifecycle.environments.get(&retry.id) {
            return stored
                .normalize_create_retry(retry, request_id, policy)
                .cloned();
        }
        let (spec, creation) = self.specs.0.get(&retry.id)?;
        let creation = creation.as_deref()?;
        creation
            .restore_admitted_resources(spec, retry, request_id, policy)
            .then(|| creation.clone())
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

    #[test]
    fn pending_resource_replay_requires_matching_original_inputs() {
        let mut admitted: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"pending","tenant_id":"tenant","image":"image","runtime_class":"runsc",
            "priority":0,"resources":{"cpu_millis":500,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        admitted.execution.limits.cpu_millis = 1000;
        let mut retry = admitted.clone();
        retry.resources.cpu_millis = 1000;
        let policy = |digest, ratios| {
            CreationResourcePolicy::try_from(pb::CreationResourcePolicy {
                ratios,
                request_resources_digest: vec![digest; 32],
            })
            .unwrap()
        };
        let mut creation = CreationSummary::with_policy(
            "request",
            Some(policy(
                1,
                Some(pb::ResourceOversubscription {
                    cpu: 2.0,
                    memory: 1.0,
                    disk: 1.0,
                }),
            )),
        )
        .unwrap();
        let current = policy(1, None);
        for (request, policy) in [("request", &policy(2, None)), ("other", &current)] {
            assert!(!creation.restore_admitted_resources(
                &admitted,
                &mut retry,
                request,
                Some(policy),
            ));
        }
        for result in [
            crate::storage::CreationResult::Unsettled,
            crate::storage::CreationResult::Success,
        ] {
            creation.result = result;
            let mut replay = retry.clone();
            creation.restore_admitted_resources(&admitted, &mut replay, "request", Some(&current));
            assert_eq!(admitted, replay);
        }
    }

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
