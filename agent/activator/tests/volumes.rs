use adx_activator::Activator;
use adx_agent_core::{
    environment::*,
    error::Error,
    volumes::{VolumeRef, VolumeSpec},
    *,
};
use adx_agent_store::{AgentState, MemoryRepository};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Platform {
    owners: Mutex<BTreeSet<String>>,
    observations: Mutex<BTreeMap<String, adx_core::environment_lifecycle::EnvironmentLifecycle>>,
    executions: Mutex<BTreeMap<String, EnvironmentObservation>>,
    fail_create: std::sync::atomic::AtomicBool,
    ensure_error: Mutex<Option<EnvironmentError>>,
    ensure_calls: std::sync::atomic::AtomicUsize,
}
impl Platform {
    fn retire(&self, id: &str, pause_retention_expired: bool) {
        self.executions.lock().unwrap().remove(id);
        let mut observations = self.observations.lock().unwrap();
        let view = observations.get_mut(id).unwrap();
        view.availability = adx_core::environment_lifecycle::Availability::Retired;
        view.pause_retention_expired = pause_retention_expired;
    }
}
#[async_trait::async_trait]
impl Environment for Platform {
    async fn observe_environment(
        &self,
        tenant: &str,
        id: &str,
        _owner: &str,
        operation: adx_core::environment_lifecycle::ObservationOperation,
        allow_pending: bool,
    ) -> Result<adx_core::environment_lifecycle::EnvironmentLifecycle, EnvironmentError> {
        use adx_core::environment_lifecycle::{
            Availability, EnvironmentLifecycle, ObservationOperation,
        };
        let executions = self.executions.lock().unwrap();
        let mut observations = self.observations.lock().unwrap();
        if !observations.contains_key(id)
            && operation == ObservationOperation::Retain
            && (allow_pending || executions.contains_key(id))
        {
            observations.insert(
                id.into(),
                EnvironmentLifecycle {
                    tenant_id: tenant.into(),
                    environment_id: id.into(),
                    availability: Availability::Pending,
                    generation: 0,
                    revision: 0,
                    pause_retention_expired: false,
                },
            );
        }
        let mut view = observations
            .get(id)
            .cloned()
            .ok_or(EnvironmentError::NotFound)?;
        if executions.contains_key(id) {
            view.availability = Availability::Live;
        }
        if operation == ObservationOperation::Release {
            observations.remove(id);
        }
        Ok(view)
    }
    async fn retain_volume(
        &self,
        _: &str,
        owner: &str,
        spec: &VolumeSpec,
        uid: &str,
    ) -> Result<(), EnvironmentError> {
        assert_eq!(spec.id, "workspace-user");
        assert_eq!(uid, "fixed-uid");
        self.owners.lock().unwrap().insert(owner.into());
        Ok(())
    }

    async fn ensure_volume(
        &self,
        _: &str,
        owner: &str,
        spec: &VolumeSpec,
    ) -> Result<VolumeRef, EnvironmentError> {
        self.ensure_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(error) = self.ensure_error.lock().unwrap().clone() {
            return Err(error);
        }
        assert_eq!(spec.id, "workspace-user");
        self.owners.lock().unwrap().insert(owner.into());
        Ok(VolumeRef {
            id: spec.id.clone(),
            uid: "fixed-uid".into(),
        })
    }
    async fn release_volumes(&self, _: &str, owner: &str) -> Result<(), EnvironmentError> {
        self.owners.lock().unwrap().remove(owner);
        Ok(())
    }
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        assert!(self.owners.lock().unwrap().contains(&request.id));
        assert_eq!(
            request.execution.mounts[0].volume_uid.as_deref(),
            Some("fixed-uid")
        );
        if self.fail_create.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(EnvironmentError::Unavailable(
                "coordinator restarting".into(),
            ));
        }
        let record = EnvironmentObservation {
            id: request.id.clone(),
            tenant: request.tenant.clone(),
            phase: EnvironmentPhase::Running,
            ready: true,
            runtime_id: None,
            message: None,
        };
        self.executions
            .lock()
            .unwrap()
            .insert(request.id.clone(), record.clone());
        Ok(record)
    }
    async fn get(
        &self,
        _: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        Ok(self.executions.lock().unwrap().get(id).cloned())
    }
    async fn delete(&self, _: &str, id: &str) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut record = self
            .executions
            .lock()
            .unwrap()
            .remove(id)
            .ok_or(EnvironmentError::NotFound)?;
        record.phase = EnvironmentPhase::Deleted;
        record.ready = false;
        Ok(record)
    }
    async fn pause(
        &self,
        _: &str,
        id: &str,
        _timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut executions = self.executions.lock().unwrap();
        let record = executions.get_mut(id).ok_or(EnvironmentError::NotFound)?;
        record.phase = EnvironmentPhase::Paused;
        record.ready = false;
        Ok(record.clone())
    }
}
fn template() -> TemplateVersion {
    serde_json::from_value(serde_json::json!({"name":"app","version":"1","image":"image","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":128},
        "volumes":[{"id":"workspace-${user}","source":{"type":"directory","storage_domain":"sfs","path":"workspaces/tenant/${user}"}}],
        "mounts":[{"type":"bind","volume_id":"workspace-${user}","target":"/workspace","options":["rw"]}]
    })).unwrap()
}
fn scope(id: &str) -> Scope {
    Scope {
        tenant: "tenant".into(),
        template: "app".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: id.into(),
    }
}
#[tokio::test]
async fn activation_ensures_before_create_and_deletion_releases_only_its_binding() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Activator::new(state.clone(), platform.clone());
    let b = Activator::new(state, platform.clone());
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let mut ids = Vec::new();
    for id in ["a", "b"] {
        let binding = a
            .activate_with_parameters(
                &scope(id),
                None,
                unix_time_millis() + 60_000,
                false,
                Some(b"user=user"),
            )
            .await
            .unwrap()
            .binding;
        assert_eq!(
            binding.volumes.get("workspace-user").map(String::as_str),
            Some("fixed-uid"),
            "activation response must include the committed Volume UID"
        );
        ids.push(binding.current.environment_id);
    }
    assert_eq!(platform.owners.lock().unwrap().len(), 2);
    b.delete_binding(&scope("a")).await.unwrap();
    assert_eq!(*platform.owners.lock().unwrap(), [ids[1].clone()].into());
    b.delete_binding(&scope("b")).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}
#[tokio::test(start_paused = true)]
async fn activation_deadline_keeps_binding_volume_association_until_explicit_deletion() {
    let platform = Arc::new(Platform::default());
    platform
        .fail_create
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let a = Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        platform.clone(),
    );
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    assert!(a
        .activate_with_parameters(
            &scope("a"),
            None,
            unix_time_millis() + 80,
            false,
            Some(b"user=user")
        )
        .await
        .is_err());
    assert!(started.elapsed() <= std::time::Duration::from_millis(80));
    let binding = a.binding(&scope("a")).await.unwrap();
    assert!(platform
        .owners
        .lock()
        .unwrap()
        .contains(&binding.current.environment_id));
    a.delete_binding(&scope("a")).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn deterministic_volume_refusals_do_not_consume_the_activation_retry_budget() {
    for error in [
        EnvironmentError::Invalid("credential rejected".into()),
        EnvironmentError::Conflict("identity mismatch".into()),
        EnvironmentError::NotFound,
    ] {
        let platform = Arc::new(Platform::default());
        *platform.ensure_error.lock().unwrap() = Some(error);
        let activator = Activator::new(
            AgentState::new(Arc::new(MemoryRepository::default())),
            platform.clone(),
        );
        activator
            .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
            .await
            .unwrap();
        let started = tokio::time::Instant::now();
        let result = activator
            .activate_with_parameters(
                &scope("a"),
                None,
                unix_time_millis() + 60_000,
                false,
                Some(b"user=user"),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(Error::Invalid(_) | Error::Conflict(_) | Error::NotFound)
            ),
            "{result:?}"
        );
        assert_eq!(
            platform
                .ensure_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        assert!(platform.executions.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn alias_upgrade_preserves_volume_uid_and_releases_only_the_retired_owner() {
    alias_upgrade_volume_ownership(false).await;
}

#[tokio::test]
async fn disabling_rebuild_before_upgrade_keeps_retention_until_binding_deletion() {
    alias_upgrade_volume_ownership(true).await;
}

async fn alias_upgrade_volume_ownership(retained: bool) {
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Activator::new(state.clone(), platform.clone()).with_paused_rebuild(retained);
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    let mut two = template();
    two.version = "2".into();
    two.image = "image:2".into();
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&two))
        .await
        .unwrap();
    let mut config = AliasConfig {
        tenant: "tenant".into(),
        template: "app".into(),
        alias: "production".into(),
        seed: "stable".into(),
        versions: vec![VersionWeight {
            version: "1".into(),
            weight: 1,
        }],
    };
    let revision = state.put_alias(&config, None).await.unwrap();
    let mut scope = scope("workspace");
    scope.template_ref = TemplateRef::Alias("production".into());
    let deadline = unix_time_millis() + 5000;
    activator
        .activate_with_parameters(&scope, None, deadline, false, Some(b"user=user"))
        .await
        .unwrap();
    let original = state.binding(&scope).await.unwrap().unwrap();
    // A later process may disable reconstruction, but it still owns cleanup
    // of the persistent retention established by the previous process.
    let activator = Activator::new(state.clone(), platform.clone());
    assert_eq!(
        original.volumes.get("workspace-user").map(String::as_str),
        Some("fixed-uid")
    );
    platform
        .executions
        .lock()
        .unwrap()
        .get_mut(&original.current.environment_id)
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    config.versions = vec![VersionWeight {
        version: "2".into(),
        weight: 1,
    }];
    state.put_alias(&config, Some(&revision)).await.unwrap();
    activator
        .reconcile_binding(&scope, adx_agent_core::unix_time_millis() + 120_000)
        .await
        .unwrap();
    let switched = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(switched.current.version, "2");
    assert_eq!(switched.volumes, original.volumes);
    assert_eq!(
        platform.owners.lock().unwrap().len(),
        if retained { 3 } else { 2 },
        "new owner must exist before old release"
    );
    activator
        .reconcile_binding(&scope, adx_agent_core::unix_time_millis() + 120_000)
        .await
        .unwrap();
    let mut expected = BTreeSet::from([switched.current.environment_id]);
    if retained {
        expected.insert(format!("binding-{}", switched.generation));
    }
    assert_eq!(*platform.owners.lock().unwrap(), expected);
    activator.delete_binding(&scope).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}

async fn create_workspace_binding(activator: &Activator, scope: &Scope) -> AgentBinding {
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template()))
        .await
        .unwrap();
    activator
        .activate_with_parameters(
            scope,
            None,
            unix_time_millis() + 60_000,
            true,
            Some(b"user=user"),
        )
        .await
        .unwrap()
        .binding
}

#[tokio::test]
async fn concurrent_expired_binding_access_reuses_volume_and_one_new_allocation() {
    let platform = Arc::new(Platform::default());
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let a = Activator::new(state.clone(), platform.clone()).with_paused_rebuild(true);
    let b = Activator::new(state.clone(), platform.clone()).with_paused_rebuild(true);
    let scope = scope("expired");
    let original = create_workspace_binding(&a, &scope).await;
    platform.retire(&original.current.environment_id, true);
    let (left, right) = tokio::join!(
        a.activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            false
        ),
        b.activate_with_cache(
            &scope,
            Some(&original.generation),
            unix_time_millis() + 60_000,
            false
        )
    );
    let left = left.unwrap().binding;
    let right = right.unwrap().binding;
    assert_eq!(left.current.environment_id, right.current.environment_id);
    assert_ne!(left.current.environment_id, original.current.environment_id);
    assert_eq!(left.generation, original.generation);
    assert_eq!(left.current.version, original.current.version);
    assert_eq!(left.volumes, original.volumes);
    assert_eq!(platform.executions.lock().unwrap().len(), 1);
    assert!(!platform
        .owners
        .lock()
        .unwrap()
        .contains(&original.current.environment_id));
    a.delete_binding(&scope).await.unwrap();
    assert!(platform.owners.lock().unwrap().is_empty());
}

#[tokio::test]
async fn paused_binding_keeps_its_id_and_non_expiry_retirement_is_not_recreated() {
    let platform = Arc::new(Platform::default());
    let a = Activator::new(
        AgentState::new(Arc::new(MemoryRepository::default())),
        platform.clone(),
    )
    .with_paused_rebuild(true);
    let scope = scope("paused");
    let original = create_workspace_binding(&a, &scope).await;
    platform
        .executions
        .lock()
        .unwrap()
        .get_mut(&original.current.environment_id)
        .unwrap()
        .phase = EnvironmentPhase::Paused;
    let paused = a
        .activate_with_cache(&scope, None, unix_time_millis() + 60_000, true)
        .await
        .unwrap();
    assert_eq!(
        paused.binding.current.environment_id,
        original.current.environment_id
    );
    platform.retire(&original.current.environment_id, false);
    assert!(a
        .activate_with_cache(&scope, None, unix_time_millis() + 60_000, true)
        .await
        .is_err());
    assert!(platform.executions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn enabling_rebuild_retains_an_existing_bindings_fixed_volume() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let platform = Arc::new(Platform::default());
    let legacy = Activator::new(state.clone(), platform.clone());
    let scope = scope("enroll-existing");
    let original = create_workspace_binding(&legacy, &scope).await;
    assert!(!original.current.observation_retained);
    let enabled = Activator::new(state.clone(), platform.clone()).with_paused_rebuild(true);
    assert!(enabled
        .reconcile_binding(&scope, unix_time_millis() + 60_000)
        .await
        .unwrap());
    let enrolled = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(
        enrolled.current.environment_id,
        original.current.environment_id
    );
    assert_eq!(enrolled.volumes, original.volumes);
    assert!(enrolled.current.observation_retained);
    assert!(platform
        .owners
        .lock()
        .unwrap()
        .contains(&format!("binding-{}", original.generation)));
}
