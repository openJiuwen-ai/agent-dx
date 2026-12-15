use adx_activator::{service_pool::RouteReadiness, Activator};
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
    deleted: Mutex<BTreeMap<String, EnvironmentObservation>>,
    released: Mutex<Vec<String>>,
    attempts: Mutex<Vec<String>>,
    lose_reply: AtomicBool,
    omit_runtime_on_create: AtomicBool,
    failed_creations: Mutex<BTreeMap<(String, u64), EnvironmentObservation>>,
    lose_delete_reply: AtomicBool,
    deletions: Mutex<Vec<String>>,
}

impl Platform {
    fn fail(&self, id: &str) {
        self.records.lock().unwrap().get_mut(id).unwrap().phase = EnvironmentPhase::Failed;
    }

    fn take_deleted(&self, id: &str) -> EnvironmentObservation {
        let mut record = self.records.lock().unwrap().remove(id).unwrap();
        record.phase = EnvironmentPhase::Deleted;
        record
    }

    fn confirm_deleted(&self, record: EnvironmentObservation) {
        self.deleted
            .lock()
            .unwrap()
            .insert(record.id.clone(), record);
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

    async fn confirm_runtime_deletion(
        &self,
        tenant: &str,
        id: &str,
        runtime_id: &str,
    ) -> Result<bool, EnvironmentError> {
        Ok(self.deleted.lock().unwrap().get(id).is_some_and(|record| {
            record.tenant == tenant && record.runtime_id.as_deref() == Some(runtime_id)
        }))
    }

    async fn confirm_failed_creation_cleanup(
        &self,
        tenant: &str,
        id: &str,
        attempt: u64,
    ) -> Result<bool, EnvironmentError> {
        Ok(self
            .failed_creations
            .lock()
            .unwrap()
            .get(&(id.into(), attempt))
            .is_some_and(|record| {
                record.tenant == tenant && record.phase == EnvironmentPhase::Deleted
            }))
    }

    async fn release_runtime_deletion(
        &self,
        _: &str,
        _: &str,
        runtime_id: &str,
    ) -> Result<(), EnvironmentError> {
        self.released.lock().unwrap().push(runtime_id.to_owned());
        Ok(())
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
            runtime_id: None,
            message: None,
        })
    }
}

#[tokio::test]
async fn retire_settles_original_suspect_receipt_only_after_exact_runtime_deletion() {
    retire_after_runtime_stops(false, false).await;
}

#[tokio::test]
async fn retire_settles_original_suspect_receipt_after_in_place_runtime_replacement() {
    retire_after_runtime_stops(true, false).await;
}

#[tokio::test]
async fn an_older_activator_can_finish_retirement_without_leaking_the_runtime_proof() {
    retire_after_runtime_stops(false, true).await;
}

async fn retire_after_runtime_stops(replaced: bool, legacy: bool) {
    use adx_agent_core::{
        activator::AliasRequest,
        service_pool::{PoolAction, PoolCommand, PoolQuery, PoolQueryKind},
        session::ReceiptUpdateKind,
    };
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let routes = Routes::default();
    let draft = shared_draft(0);
    state.publish("tenant", &draft).await.unwrap();
    let update = alias("prod", 1);
    service.update_alias(&update).await.unwrap();
    service.reconcile_service_pools(&routes).await.unwrap();
    let member = first_member(&state, &update).await;
    let id = &member.environment_id;
    let runtime_id = route_member(&platform, &routes, id);
    service.reconcile_service_pools(&routes).await.unwrap();
    let request = call("request", "one", Some(0));
    let deadline = adx_agent_core::unix_time_millis() + 20_000;
    let receipt = reserve(&state, &request, deadline).await;
    for kind in [ReceiptUpdateKind::Forwarding, ReceiptUpdateKind::Suspect] {
        state
            .transition_receipt(&receipt, kind, deadline)
            .await
            .unwrap();
    }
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
    let in_flight = async || {
        state
            .session(&request.scope)
            .await
            .unwrap()
            .unwrap()
            .in_flight
    };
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
    routes.0.lock().unwrap().remove(id);
    let mut record = platform.take_deleted(id);
    service.reconcile_service_pools(&routes).await.unwrap();
    assert!(
        !current_member(&state, &member.binding)
            .await
            .old_runtime_terminated
    );

    record.runtime_id = Some("different-runtime".into());
    if replaced {
        platform.records.lock().unwrap().insert(
            id.clone(),
            EnvironmentObservation {
                phase: EnvironmentPhase::Running,
                ready: true,
                ..record.clone()
            },
        );
    }
    platform.confirm_deleted(record.clone());
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_eq!(read_receipt().await["phase"], "suspect");
    assert_eq!(in_flight().await, 1);

    record.runtime_id = Some(runtime_id.clone());
    platform.confirm_deleted(record);
    service.reconcile_service_pools(&routes).await.unwrap();
    let stopped = current_member(&state, &member.binding).await;
    assert!(stopped.runtime_teardown_confirmed);
    assert!(!stopped.old_runtime_terminated);
    if legacy {
        // The previous Activator could settle and remove the member without
        // releasing the proof it read from Platform.
        state.sweep_service_activity(&stopped).await.unwrap();
        assert!(state
            .begin_service_member_delete(&stopped)
            .await
            .unwrap()
            .is_some());
        state.finish_service_member_delete(&stopped).await.unwrap();
    }
    service.reconcile_service_pools(&routes).await.unwrap();
    let settled = read_receipt().await;
    assert_eq!(settled["phase"], "completed");
    assert_eq!(settled["admission_id"], receipt.admission_id);
    assert_eq!(settled["mapping_revision"], receipt.mapping.revision);
    assert_eq!(in_flight().await, 0);
    let operation = state
        .query_service_pool(&PoolQuery {
            scope,
            query: PoolQueryKind::Operation {
                operation_id: retire.operation_id,
            },
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation["operation"]["status"], "complete");
    assert_eq!(operation["operation"]["revision"], retire.revision);
    if legacy {
        assert!(platform.deletions.lock().unwrap().is_empty());
    } else {
        assert_eq!(
            platform.deletions.lock().unwrap().as_slice(),
            std::slice::from_ref(id)
        );
    }
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_eq!(
        platform.released.lock().unwrap().as_slice(),
        std::slice::from_ref(&runtime_id)
    );
    assert!(state
        .service_runtime_retentions(&update.config, None, 10)
        .await
        .unwrap()
        .is_empty());
}

#[derive(Default)]
struct Routes(Mutex<BTreeMap<String, String>>);

#[async_trait::async_trait]
impl RouteReadiness for Routes {
    async fn is_ready(
        &self,
        _: &str,
        environment: &str,
        runtime: &str,
    ) -> adx_activator::Result<bool> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .get(environment)
            .is_some_and(|id| id == runtime))
    }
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

fn route_member(platform: &Platform, routes: &Routes, id: &str) -> String {
    let mut records = platform.records.lock().unwrap();
    let running = records.get_mut(id).unwrap();
    running.ready = true;
    let runtime = running.runtime_id.clone().unwrap();
    routes.0.lock().unwrap().insert(id.into(), runtime.clone());
    runtime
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
async fn pool_reuses_stable_id_and_waits_for_its_exact_gateway_route() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state.clone(), platform.clone());
    let routes = Routes::default();
    let draft = shared_draft(0);
    state.publish("tenant", &draft).await.unwrap();
    a.reconcile_service_pools(&routes).await.unwrap();
    assert!(platform.attempts.lock().unwrap().is_empty());

    let prod = alias("prod", 2);
    let beta = alias("beta", 1);
    a.update_alias(&prod).await.unwrap();
    b.update_alias(&beta).await.unwrap();
    platform.lose_reply.store(true, Ordering::SeqCst);
    a.reconcile_service_pools(&routes).await.unwrap();
    b.reconcile_service_pools(&routes).await.unwrap();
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
    // Both an absent route and a route for the previous runtime must keep the member unavailable.
    for (service, stale) in [(&a, true), (&b, false)] {
        service.reconcile_service_pools(&routes).await.unwrap();
        for member in &members {
            assert_eq!(
                current_member(&state, &member.binding).await.phase,
                ServiceMemberPhase::Unknown
            );
            let runtime = if stale {
                "old-runtime".into()
            } else {
                format!("runtime-{}", member.environment_id)
            };
            routes
                .0
                .lock()
                .unwrap()
                .insert(member.environment_id.clone(), runtime);
        }
    }
    a.reconcile_service_pools(&routes).await.unwrap();
    for member in &members {
        assert_eq!(
            current_member(&state, &member.binding).await.phase,
            ServiceMemberPhase::Ready
        );
    }
    let member = members[0];
    platform.fail(&member.environment_id);
    b.reconcile_service_pools(&routes).await.unwrap();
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
    let routes = Routes::default();
    let mut update = two_version_alias(&state, &service).await;

    platform
        .omit_runtime_on_create
        .store(!observed_runtime, Ordering::SeqCst);
    service.reconcile_service_pools(&routes).await.unwrap();
    let old = first_member(&state, &update).await;
    assert_eq!(old.phase, ServiceMemberPhase::Starting);
    assert_eq!(old.runtime_id.is_some(), observed_runtime);
    assert!(!old.runtime_deletion_retained);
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

    let proof = platform.take_deleted(&old.environment_id);
    assert!(platform
        .get("tenant", &old.environment_id)
        .await
        .unwrap()
        .is_none());
    update.operation_id = Some("switch-after-failed-start".into());
    update.config.versions[0].version = "2".into();
    service.update_alias(&update).await.unwrap();
    service.reconcile_service_pools(&routes).await.unwrap();

    let assert_still_deleting = || async {
        let members = state
            .service_members(&update.config, None, 10)
            .await
            .unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].1.environment_id, old.environment_id);
        assert_eq!(members[0].1.phase, ServiceMemberPhase::Deleting);
    };
    assert_still_deleting().await;

    let mut other_runtime = proof.clone();
    other_runtime.runtime_id = Some("wrong-runtime".into());
    platform.confirm_deleted(other_runtime);
    platform
        .failed_creations
        .lock()
        .unwrap()
        .insert((old.environment_id.clone(), 1), proof.clone());
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_still_deleting().await;

    platform.confirm_deleted(proof.clone());
    platform
        .failed_creations
        .lock()
        .unwrap()
        .insert((old.environment_id.clone(), 0), proof);
    service.reconcile_service_pools(&routes).await.unwrap();
    assert!(state
        .service_member_by_environment("tenant", &old.environment_id)
        .await
        .unwrap()
        .is_none());
    service.reconcile_service_pools(&routes).await.unwrap();
    let new = first_member(&state, &update).await;
    assert_eq!(new.binding.template_ref.name(), "2");
    assert_ne!(new.environment_id, old.environment_id);
    route_member(&platform, &routes, &new.environment_id);
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_eq!(
        environment_phase(&state, &new).await,
        ServiceMemberPhase::Ready
    );
}

#[tokio::test]
async fn confirmed_failed_member_is_replaced_at_unchanged_target() {
    use adx_agent_core::{
        activator::AliasRequest,
        service_pool::{PoolAction, PoolCommand},
        session::{Admission, SessionPhase},
    };
    use std::sync::atomic::AtomicU64;
    let clock = Arc::new(AtomicU64::new(adx_agent_core::unix_time_millis()));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let routes = Routes::default();
    let draft = shared_draft(0);
    state.publish("tenant", &draft).await.unwrap();
    let mut update = alias("prod", 1);
    update.service_pool.as_mut().unwrap().max_replicas = 1;
    service.update_alias(&update).await.unwrap();
    service.reconcile_service_pools(&routes).await.unwrap();

    let members = || state.service_members(&update.config, None, 10);
    let old = members().await.unwrap().remove(0).1;
    route_member(&platform, &routes, &old.environment_id);
    for _ in 0..2 {
        service.reconcile_service_pools(&routes).await.unwrap();
    }
    assert_eq!(
        members().await.unwrap()[0].1.phase,
        ServiceMemberPhase::Ready
    );
    let request = call("original", "still-within-ttl", Some(600));
    let deadline = adx_agent_core::unix_time_millis() + 20_000;
    let receipt = reserve(&state, &request, deadline).await;
    let mut idle_request = request.clone();
    idle_request.scope.session = "idle-session".into();
    let idle_receipt = reserve(&state, &idle_request, deadline).await;
    state
        .complete_service_request(&idle_request, &idle_receipt.admission_id)
        .await
        .unwrap();
    let idle_before = state.session(&idle_request.scope).await.unwrap().unwrap();

    platform.fail(&old.environment_id);
    for _ in 0..2 {
        service.reconcile_service_pools(&routes).await.unwrap();
    }
    let failed = members().await.unwrap().remove(0).1;
    assert_eq!(failed.phase, ServiceMemberPhase::Failed);
    assert!(!failed.old_runtime_stopped());
    assert!(platform.deletions.lock().unwrap().is_empty());

    platform.confirm_deleted(platform.take_deleted(&old.environment_id));
    for _ in 0..4 {
        service.reconcile_service_pools(&routes).await.unwrap();
    }
    let current = members().await.unwrap();
    assert_eq!(current.len(), 1);
    assert_ne!(current[0].1.environment_id, old.environment_id);
    assert!(state
        .service_member_by_environment("tenant", &old.environment_id)
        .await
        .unwrap()
        .is_none());
    assert!(state.binding(&old.binding).await.unwrap().is_none());
    let detached = state.session(&request.scope).await.unwrap().unwrap();
    assert_eq!(detached.phase, SessionPhase::RecoveryRequired);
    assert!(detached.member_detached);
    assert_eq!(detached.mapping, receipt.mapping);
    assert_eq!(detached.in_flight, 0);
    assert!(detached.idle_deadline_unix_ms.unwrap() > deadline);
    let pool = prod_pool(&state).await;
    assert_eq!(pool.target_by_version, pool.allocated_by_version);
    assert_eq!(pool.physical_members(), 1);
    assert_eq!(pool.draining_by_version.values().sum::<u32>(), 0);
    assert_eq!(*platform.deletions.lock().unwrap(), [old.environment_id]);

    idle_request.request_id = "fresh".into();
    assert!(matches!(
        state
            .try_admit_service(&idle_request, deadline)
            .await
            .unwrap(),
        Admission::Full { .. }
    ));
    assert!(state.cancel_wait(&idle_request).await.unwrap());
    let replacement = &current[0].1;
    route_member(&platform, &routes, &replacement.environment_id);
    for _ in 0..2 {
        service.reconcile_service_pools(&routes).await.unwrap();
    }
    assert!(matches!(
        state.try_admit_service(&request, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
    state
        .command_service_pool(&PoolCommand {
            scope: AliasRequest {
                tenant: "tenant".into(),
                template: "chat".into(),
                alias: "prod".into(),
            },
            operation_id: "reset-with-context-loss".into(),
            expected_revision: detached.mapping.revision,
            action: PoolAction::Rebuild {
                session_id: request.scope.session,
                accept_context_loss: true,
            },
        })
        .await
        .unwrap();
    let rebound = state.session(&detached.scope).await.unwrap().unwrap();
    assert!(!rebound.member_detached);
    assert_eq!(rebound.mapping.environment_id, replacement.environment_id);
    let idle_detached = state.session(&idle_request.scope).await.unwrap().unwrap();
    assert_eq!(
        idle_detached.idle_deadline_unix_ms,
        idle_before.idle_deadline_unix_ms
    );
    let original_cutoff = idle_before.idle_deadline_unix_ms.unwrap();
    clock.store(original_cutoff - 1, Ordering::SeqCst);
    assert!(state.session(&idle_request.scope).await.unwrap().is_some());
    clock.store(original_cutoff, Ordering::SeqCst);
    assert!(state.session(&idle_request.scope).await.unwrap().is_none());
    let new = reserve(&state, &idle_request, original_cutoff + 10_000).await;
    assert_eq!(new.mapping.environment_id, replacement.environment_id);
    assert_ne!(new.mapping.revision, idle_receipt.mapping.revision);
}

#[tokio::test]
async fn cutover_releases_capacity_after_restarted_node_confirms_old_runtime_deletion() {
    use adx_agent_core::session::Admission;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let service = Activator::new(state.clone(), platform.clone());
    let routes = Routes::default();
    let mut update = two_version_alias(&state, &service).await;
    service.reconcile_service_pools(&routes).await.unwrap();
    let old = first_member(&state, &update).await;
    let old_runtime = route_member(&platform, &routes, &old.environment_id);
    service.reconcile_service_pools(&routes).await.unwrap();

    let deadline = adx_agent_core::unix_time_millis() + 20_000;
    let one = call("first", "old", Some(120));
    let first = reserve(&state, &one, deadline).await;
    update.operation_id = Some("switch".into());
    update.config.versions[0].version = "2".into();
    service.update_alias(&update).await.unwrap();
    state
        .plan_service_capacity(&prod_pool(&state).await)
        .await
        .unwrap();
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_eq!(
        environment_phase(&state, &old).await,
        ServiceMemberPhase::Draining
    );
    assert!(matches!(
        state
            .try_admit_service(&call("first", "new", None), deadline)
            .await
            .unwrap(),
        Admission::Full { .. }
    ));
    let switched = prod_pool(&state).await;
    assert_eq!(switched.config.select("new").unwrap(), "2");
    assert_eq!(state.waiting_counts(&switched).await.unwrap(), (1, 0));
    let last = call("end", "old", Some(0));
    let end = reserve(&state, &last, deadline).await;
    assert_eq!(end.mapping.runtime_id, old_runtime);
    state
        .complete_service_request(&one, &first.admission_id)
        .await
        .unwrap();
    state
        .complete_service_request(&last, &end.admission_id)
        .await
        .unwrap();
    platform.lose_delete_reply.store(true, Ordering::SeqCst);
    service.reconcile_service_pools(&routes).await.unwrap();
    let pool = prod_pool(&state).await;
    assert_eq!(pool.physical_members(), 1);
    assert_eq!(
        environment_phase(&state, &old).await,
        ServiceMemberPhase::Deleting
    );
    // The node comes back and removes the sandbox. The pool's next delete
    // sees NotFound, while the exact teardown proof is still pending.
    let deleted = platform.take_deleted(&old.environment_id);
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_eq!(prod_pool(&state).await.physical_members(), 1);

    platform.confirm_deleted(deleted);
    service.reconcile_service_pools(&routes).await.unwrap();
    assert_eq!(prod_pool(&state).await.physical_members(), 0);
    service.reconcile_service_pools(&routes).await.unwrap();
    let new = first_member(&state, &update).await;
    assert_eq!(new.binding.template_ref.name(), "2");
    assert_ne!(new.environment_id, old.environment_id);
    assert_eq!(
        *platform.deletions.lock().unwrap(),
        vec![old.environment_id; 3]
    );
}
