use adx_activator::Activator;
use adx_agent_core::{
    activator::{AliasUpdate, ServiceSelector},
    environment::{
        CreateEnvironment, Environment, EnvironmentError, EnvironmentObservation, EnvironmentPhase,
    },
    session::{AdmissionRequest, SessionScope},
    Protocol, TemplateDraft,
};
use adx_agent_store::{AgentState, MemoryRepository, ServiceMember, ServiceMemberPhase};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

#[derive(Default)]
struct Platform {
    records: Mutex<BTreeMap<String, EnvironmentObservation>>,
    attempts: Mutex<Vec<String>>,
    lose_reply: AtomicBool,
    omit_runtime_on_create: AtomicBool,
    lose_delete_reply: AtomicBool,
    deletions: Mutex<Vec<String>>,
}

impl Platform {
    fn fail(&self, id: &str) {
        self.records.lock().unwrap().get_mut(id).unwrap().phase = EnvironmentPhase::Failed;
    }
}

#[async_trait::async_trait]
impl Environment for Platform {
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.attempts.lock().unwrap().push(request.id.clone());
        let mut value = self
            .records
            .lock()
            .unwrap()
            .entry(request.id.clone())
            .or_insert_with(|| EnvironmentObservation {
                id: request.id.clone(),
                tenant: request.tenant.clone(),
                phase: EnvironmentPhase::Running,
                ready: false,
                assignment_generation: Some(7),
                creation_generation: Some(7),
                runtime_id: Some(format!("runtime-{}", request.id)),
                message: None,
            })
            .clone();
        if self.omit_runtime_on_create.swap(false, Ordering::SeqCst) {
            value.runtime_id = None;
        }
        if self.lose_reply.swap(false, Ordering::SeqCst) {
            Err(EnvironmentError::OutcomeUnknown("lost create reply".into()))
        } else {
            Ok(value)
        }
    }

    async fn get(
        &self,
        _: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        Ok(self.records.lock().unwrap().get(id).cloned())
    }

    async fn stop(&self, tenant: &str, id: &str, generation: u64) -> Result<(), EnvironmentError> {
        assert_eq!(generation, 7);
        self.delete(tenant, id).await.map(|_| ())
    }

    async fn delete(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.deletions.lock().unwrap().push(id.to_owned());
        if self.lose_delete_reply.swap(false, Ordering::SeqCst) {
            return Err(EnvironmentError::OutcomeUnknown(
                "lost deletion reply".into(),
            ));
        }
        if self.records.lock().unwrap().remove(id).is_none() {
            return Err(EnvironmentError::NotFound);
        }
        Ok(EnvironmentObservation {
            id: id.into(),
            tenant: tenant.into(),
            phase: EnvironmentPhase::Deleted,
            ready: false,
            assignment_generation: Some(7),
            creation_generation: Some(7),
            runtime_id: None,
            message: None,
        })
    }
}

#[tokio::test]
async fn healthy_member_retires_after_lost_ingress_without_external_stop() {
    use adx_agent_core::{
        activator::AliasRequest,
        service_pool::{PoolAction, PoolCommand, PoolQuery, PoolQueryKind},
        session::ReceiptUpdateKind,
    };
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(
        adx_agent_core::unix_time_millis(),
    ));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let draft = shared_draft(0);
    state.publish("tenant", &draft).await.unwrap();
    let update = alias("prod", 1);
    service.update_alias(&update).await.unwrap();
    service.reconcile_service_pools().await.unwrap();
    let member = first_member(&state, &update).await;
    let id = &member.environment_id;
    ready_member(&platform, id);
    service.reconcile_service_pools().await.unwrap();
    let request = call("request", "one", Some(0));
    let deadline = adx_agent_core::unix_time_millis() + 20_000;
    let receipt = reserve(&state, &request, deadline).await;
    state
        .transition_receipt(&receipt, ReceiptUpdateKind::Forwarding, deadline)
        .await
        .unwrap();
    let scope = AliasRequest {
        tenant: "tenant".into(),
        template: "chat".into(),
        alias: "prod".into(),
    };
    let pool = prod_pool(&state).await;
    let retire = state
        .command_service_pool(&PoolCommand {
            scope: scope.clone(),
            operation_id: "retire".into(),
            expected_revision: pool.scale_revision,
            action: PoolAction::Retire,
        })
        .await
        .unwrap();
    let receipt_query = PoolQuery {
        scope: scope.clone(),
        query: PoolQueryKind::Receipt {
            session_id: "one".into(),
            request_id: "request".into(),
        },
    };

    let read_receipt = async || {
        state
            .query_service_pool(&receipt_query)
            .await
            .unwrap()
            .unwrap()
    };
    service.reconcile_service_pools().await.unwrap();
    assert_eq!(read_receipt().await["phase"], "forwarding");
    assert_eq!(prod_pool(&state).await.committed_slots(), 1);
    clock.fetch_add(16_000, Ordering::SeqCst);
    let recovered = Activator::new(state.clone(), platform.clone());
    for _ in 0..3 {
        recovered.reconcile_service_pools().await.unwrap();
    }
    assert_eq!(read_receipt().await["phase"], "suspect");
    assert!(state.session(&request.scope).await.unwrap().is_none());
    assert_eq!(prod_pool(&state).await.committed_slots(), 0);
    assert_eq!(*platform.deletions.lock().unwrap(), vec![id.clone()]);
    let status = state
        .query_service_pool(&PoolQuery {
            scope,
            query: PoolQueryKind::Operation {
                operation_id: retire.operation_id,
            },
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status["operation"]["status"], "complete");
}

async fn two_version_alias(state: &AgentState, service: &Activator) -> AliasUpdate {
    let draft = shared_draft(0);
    for _ in 0..2 {
        state.publish("tenant", &draft).await.unwrap();
    }
    let mut update = alias("prod", 1);
    update.service_pool.as_mut().unwrap().max_replicas = 1;
    update.expected_revision = Some(service.update_alias(&update).await.unwrap().revision);
    update
}

async fn first_member(state: &AgentState, update: &AliasUpdate) -> ServiceMember {
    state
        .service_members(&update.config, None, 10)
        .await
        .unwrap()
        .remove(0)
        .1
}

async fn environment_phase(state: &AgentState, member: &ServiceMember) -> ServiceMemberPhase {
    state
        .service_member_by_environment("tenant", &member.environment_id)
        .await
        .unwrap()
        .unwrap()
        .phase
}

async fn current_member(state: &AgentState, binding: &adx_agent_core::Scope) -> ServiceMember {
    state
        .service_member_by_binding(binding)
        .await
        .unwrap()
        .unwrap()
}

async fn prod_pool(state: &AgentState) -> adx_agent_store::PoolIntent {
    state
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap()
}

async fn reserve(
    state: &AgentState,
    request: &AdmissionRequest,
    deadline: u64,
) -> adx_agent_core::session::Receipt {
    match state.try_admit_service(request, deadline).await.unwrap() {
        adx_agent_core::session::Admission::Reserved(receipt) => receipt,
        other => panic!(
            "expected reservation for {}, got {other:?}",
            request.request_id
        ),
    }
}

fn ready_member(platform: &Platform, id: &str) -> String {
    let mut records = platform.records.lock().unwrap();
    let running = records.get_mut(id).unwrap();
    running.ready = true;
    running.runtime_id.clone().unwrap()
}

fn call(id: &str, session: &str, ttl: Option<u32>) -> AdmissionRequest {
    AdmissionRequest {
        scope: SessionScope {
            tenant: "tenant".into(),
            template: "chat".into(),
            alias: "prod".into(),
            session: session.into(),
        },
        request_id: id.into(),
        owner: "fixture".into(),
        service: ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
        ttl_seconds: ttl,
        member_id: None,
        retry_of: None,
        transient: false,
        metadata_digest: None,
    }
}

fn shared_draft(wait_ms: u32) -> TemplateDraft {
    let mut draft: TemplateDraft = serde_json::from_value(json!({
        "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "shared_service":true,"service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
    }))
    .unwrap();
    draft.admission_wait_timeout_ms = std::num::NonZeroU32::new(wait_ms);
    draft
}

fn alias(name: &str, replicas: u32) -> AliasUpdate {
    serde_json::from_value(json!({
        "rules_omitted": true,
        "config": {
            "tenant": "tenant", "template": "chat", "alias": name,
            "seed": "seed", "versions": [{"version": "1","weight": 1}]
        },
        "operation_id": "initial",
        "service_pool": {
            "reserved_replicas": replicas, "max_replicas": 3,
            "target_cpu_percent": 65, "target_memory_percent": 70, "target_concurrency":8
        }
    }))
    .unwrap()
}

#[tokio::test]
async fn pool_reuses_stable_id_and_admits_ready_runtime_without_gateway() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state.clone(), platform.clone());
    let draft = shared_draft(0);
    state.publish("tenant", &draft).await.unwrap();
    a.reconcile_service_pools().await.unwrap();
    assert!(platform.attempts.lock().unwrap().is_empty());

    let prod = alias("prod", 2);
    let beta = alias("beta", 1);
    a.update_alias(&prod).await.unwrap();
    b.update_alias(&beta).await.unwrap();
    platform.lose_reply.store(true, Ordering::SeqCst);
    a.reconcile_service_pools().await.unwrap();
    b.reconcile_service_pools().await.unwrap();
    let prod_members = state.service_members(&prod.config, None, 10).await.unwrap();
    let beta_members = state.service_members(&beta.config, None, 10).await.unwrap();
    assert_eq!(prod_members.len(), 2);
    assert_eq!(beta_members.len(), 1);
    let members: Vec<_> = prod_members
        .iter()
        .chain(&beta_members)
        .map(|(_, member)| member)
        .collect();
    for member in &members {
        assert_eq!(member.phase, ServiceMemberPhase::Starting);
        platform
            .records
            .lock()
            .unwrap()
            .get_mut(&member.environment_id)
            .unwrap()
            .ready = true;
    }
    assert_eq!(platform.attempts.lock().unwrap().len(), 3);
    for service in [&a, &b] {
        service.reconcile_service_pools().await.unwrap();
    }
    a.reconcile_service_pools().await.unwrap();
    for member in &members {
        assert_eq!(
            current_member(&state, &member.binding).await.phase,
            ServiceMemberPhase::Ready
        );
    }
    let member = members[0];
    assert!(matches!(
        a.binding(&member.binding).await,
        Err(adx_activator::Error::NotFound)
    ));
    assert!(matches!(
        b.delete_binding(&member.binding).await,
        Err(adx_activator::Error::NotFound)
    ));
    assert!(platform.deletions.lock().unwrap().is_empty());
    platform.fail(&member.environment_id);
    b.reconcile_service_pools().await.unwrap();
    assert_eq!(
        current_member(&state, &member.binding).await.phase,
        ServiceMemberPhase::Failed
    );
    assert_eq!(platform.attempts.lock().unwrap().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn saturated_admission_keeps_its_budget_and_wakes_for_a_released_slot() {
    use adx_agent_core::{session::Admission, transport::RequestProgress};
    use std::sync::atomic::AtomicU64;
    let clock = Arc::new(AtomicU64::new(1000));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
    let service = Activator::new(state.clone(), Arc::new(Platform::default()));
    let draft = shared_draft(4000);
    state.publish("tenant", &draft).await.unwrap();
    let mut update = alias("prod", 1);
    let policy = update.service_pool.as_mut().unwrap();
    policy.admission_wait_timeout_ms = std::num::NonZeroU32::new(100);
    let snapshot = service.update_alias(&update).await.unwrap();
    let member = state
        .reserve_service_member(&update.config, &snapshot.revision, "1", None)
        .await
        .unwrap()
        .unwrap();
    state
        .observe_service_member(&member, ServiceMemberPhase::Ready, Some("runtime"))
        .await
        .unwrap();
    let request = |id: String| call(&id, "s1", Some(120));
    let original = request("admitted-0".into());
    let receipt = reserve(&state, &original, 10_000).await;
    for index in 1..8 {
        reserve(&state, &request(format!("admitted-{index}")), 10_000).await;
    }
    let wait = |req: AdmissionRequest| {
        let state = state.clone();
        tokio::spawn(async move {
            state
                .admit_service(&req, 10_000, &RequestProgress::default())
                .await
        })
    };
    let first = wait(request("first-wait".into()));
    tokio::task::yield_now().await;
    assert!(!first.is_finished());
    update.expected_revision = Some(snapshot.revision);
    update.operation_id = Some("updated-timeout".into());
    update
        .service_pool
        .as_mut()
        .unwrap()
        .admission_wait_timeout_ms = std::num::NonZeroU32::new(800);
    service.update_alias(&update).await.unwrap();
    clock.store(1100, Ordering::SeqCst);
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert!(first.is_finished());
    assert!(matches!(
        first.await.unwrap(),
        Err(adx_activator::Error::AdmissionWaitTimeout)
    ));

    let second = wait(request("second-wait".into()));
    tokio::task::yield_now().await;
    assert!(!second.is_finished());
    state
        .complete_service_request(&original, &receipt.admission_id)
        .await
        .unwrap();
    clock.store(1200, Ordering::SeqCst);
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert_eq!(second.await.unwrap().unwrap().mapping, receipt.mapping);
    // The store can observe expiration between the caller's clock read and queue lookup.
    let expired = request("elapsed-in-store".into());
    assert!(matches!(
        state.try_admit_service(&expired, 10_000).await.unwrap(),
        Admission::Full { until: 2000 }
    ));
    clock.store(2000, Ordering::SeqCst);
    assert!(matches!(
        state
            .admit_service(&expired, 10_000, &RequestProgress::default())
            .await,
        Err(adx_activator::Error::AdmissionWaitTimeout)
    ));
}

#[tokio::test]
async fn failed_startup_releases_the_only_slot_when_runtime_was_observed() {
    failed_startup_releases_the_only_slot(true).await;
}

#[tokio::test]
async fn failed_startup_releases_the_only_slot_when_runtime_was_never_observed() {
    failed_startup_releases_the_only_slot(false).await;
}

async fn failed_startup_releases_the_only_slot(observed_runtime: bool) {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let mut update = two_version_alias(&state, &service).await;

    platform
        .omit_runtime_on_create
        .store(!observed_runtime, Ordering::SeqCst);
    service.reconcile_service_pools().await.unwrap();
    let old = first_member(&state, &update).await;
    assert_eq!(old.phase, ServiceMemberPhase::Starting);
    assert_eq!(old.runtime_id.is_some(), observed_runtime);

    assert_eq!(old.creation_attempt, Some(0));
    if !observed_runtime {
        // A retry can be scheduled without ever sending its Create request.
        let binding = state.binding(&old.binding).await.unwrap().unwrap();
        let deferred = state
            .defer_creation(
                &binding,
                &binding.current,
                &Default::default(),
                true,
                adx_agent_core::unix_time_millis(),
            )
            .await
            .unwrap();
        assert_eq!(deferred.creation_attempts[&old.environment_id].number, 1);
    }

    platform.records.lock().unwrap().remove(&old.environment_id);
    update.operation_id = Some("switch-after-failed-start".into());
    update.config.versions[0].version = "2".into();
    service.update_alias(&update).await.unwrap();
    for _ in 0..3 {
        service.reconcile_service_pools().await.unwrap();
    }
    assert_eq!(prod_pool(&state).await.committed_slots(), 1);
    let members = state
        .observed_members(&prod_pool(&state).await)
        .await
        .unwrap();
    assert!(members
        .iter()
        .any(|m| m.binding.template_ref.name() == "2" && m.environment_id != old.environment_id));
    assert!(
        members
            .iter()
            .any(|m| m.environment_id == old.environment_id
                && m.phase == ServiceMemberPhase::Deleting)
    );
}

#[tokio::test]
async fn lost_stop_reply_does_not_block_cutover_or_allow_stale_ready() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let mut update = two_version_alias(&state, &service).await;
    service.reconcile_service_pools().await.unwrap();
    let old = first_member(&state, &update).await;
    ready_member(&platform, &old.environment_id);
    service.reconcile_service_pools().await.unwrap();
    let old = current_member(&state, &old.binding).await;
    update.operation_id = Some("cutover".into());
    update.config.versions[0].version = "2".into();
    service.update_alias(&update).await.unwrap();
    platform.lose_delete_reply.store(true, Ordering::SeqCst);
    service.reconcile_service_pools().await.unwrap();
    assert_eq!(prod_pool(&state).await.committed_slots(), 0);
    state
        .observe_service_member(&old, ServiceMemberPhase::Ready, old.runtime_id.as_deref())
        .await
        .unwrap();
    assert_eq!(
        environment_phase(&state, &old).await,
        ServiceMemberPhase::Deleting
    );
    service.reconcile_service_pools().await.unwrap();
    assert_eq!(prod_pool(&state).await.committed_slots(), 1);
    assert_eq!(
        first_member(&state, &update)
            .await
            .binding
            .template_ref
            .name(),
        "2"
    );
}

#[tokio::test]
async fn failed_member_waits_for_forwarding_then_replaces_at_fixed_target() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let update = two_version_alias(&state, &service).await;
    service.reconcile_service_pools().await.unwrap();
    let old = first_member(&state, &update).await;
    ready_member(&platform, &old.environment_id);
    service.reconcile_service_pools().await.unwrap();
    let request = call("original", "session", Some(600));
    let deadline = adx_agent_core::unix_time_millis() + 30000;
    let receipt = reserve(&state, &request, deadline).await;
    state
        .transition_receipt(
            &receipt,
            adx_agent_core::session::ReceiptUpdateKind::Forwarding,
            deadline,
        )
        .await
        .unwrap();
    platform.fail(&old.environment_id);
    for _ in 0..3 {
        service.reconcile_service_pools().await.unwrap();
    }
    assert_eq!(prod_pool(&state).await.committed_slots(), 1);
    assert!(platform.deletions.lock().unwrap().is_empty());
    state
        .complete_service_request(&request, &receipt.admission_id)
        .await
        .unwrap();
    for _ in 0..3 {
        service.reconcile_service_pools().await.unwrap();
    }
    assert!(state.session(&request.scope).await.unwrap().is_none());
    let replacement = first_member(&state, &update).await;
    assert_ne!(replacement.environment_id, old.environment_id);
    ready_member(&platform, &replacement.environment_id);
    service.reconcile_service_pools().await.unwrap();
    let new = reserve(&state, &call("next", "session", None), deadline).await;
    assert_ne!(new.mapping.runtime_id, receipt.mapping.runtime_id);
}

#[tokio::test]
async fn missing_environment_recovers_service_without_claiming_cleanup() {
    use adx_agent_core::{
        activator::AliasRequest,
        service_pool::{PoolQuery, PoolQueryKind},
        session::{Admission, ReceiptPhase, ReceiptUpdateKind},
    };
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(
        adx_agent_core::unix_time_millis(),
    ));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let update = two_version_alias(&state, &service).await;
    service.reconcile_service_pools().await.unwrap();
    let old = first_member(&state, &update).await;
    ready_member(&platform, &old.environment_id);
    service.reconcile_service_pools().await.unwrap();
    let input = call("lost", "one", Some(600));
    let deadline = clock.load(Ordering::SeqCst) + 60_000;
    let r = reserve(&state, &input, deadline).await;
    state
        .transition_receipt(&r, ReceiptUpdateKind::Forwarding, deadline)
        .await
        .unwrap();
    platform.records.lock().unwrap().remove(&old.environment_id);
    service.reconcile_service_pools().await.unwrap();
    assert!(current_member(&state, &old.binding).await.fenced);
    clock.fetch_add(16_000, Ordering::SeqCst);
    let other = Activator::new(state.clone(), platform.clone());
    for _ in 0..4 {
        let (a, b) = tokio::join!(
            service.reconcile_service_pools(),
            other.reconcile_service_pools()
        );
        a.unwrap();
        b.unwrap();
        assert!(prod_pool(&state).await.committed_slots() <= 1);
    }
    let members = state
        .observed_members(&prod_pool(&state).await)
        .await
        .unwrap();
    assert_eq!(members.len(), 2);
    let new = members
        .iter()
        .find(|m| m.environment_id != old.environment_id)
        .unwrap();
    ready_member(&platform, &new.environment_id);
    other.reconcile_service_pools().await.unwrap();
    let status = state
        .query_service_pool(&PoolQuery {
            scope: AliasRequest {
                tenant: "tenant".into(),
                template: "chat".into(),
                alias: "prod".into(),
            },
            query: PoolQueryKind::Status,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status["serving_members"], 1);
    assert_eq!(status["cleanup_pending"], 1);
    assert_eq!(status["in_flight"], 0);
    assert!(
        matches!(state.try_admit_service(&input,deadline).await.unwrap(),
        Admission::Duplicate(saved) if saved.phase==ReceiptPhase::Suspect && !saved.unsent)
    );
    let next = reserve(&state, &call("next", "one", None), deadline).await;
    assert_eq!(next.mapping.environment_id, new.environment_id);
    state
        .complete_service_request(&input, &r.admission_id)
        .await
        .unwrap();
    assert_eq!(
        current_member(&state, &new.binding).await.running_requests,
        1
    );
}
